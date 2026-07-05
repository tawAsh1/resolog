package codebuild

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscb "github.com/aws/aws-sdk-go-v2/service/codebuild"
	"github.com/aws/aws-sdk-go-v2/service/codebuild/types"

	"github.com/tawAsh1/resolog"
)

// fakeAPI answers BatchGetBuilds from a map of id -> Build (mutable, guarded
// by mu, to simulate a build progressing across polls), and
// ListBuildsForProject from a map of project -> build ids.
type fakeAPI struct {
	mu      sync.Mutex
	builds  map[string]types.Build
	project map[string][]string
}

func (f *fakeAPI) setBuild(id string, b types.Build) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.builds == nil {
		f.builds = map[string]types.Build{}
	}
	f.builds[id] = b
}

func (f *fakeAPI) BatchGetBuilds(ctx context.Context, in *awscb.BatchGetBuildsInput, _ ...func(*awscb.Options)) (*awscb.BatchGetBuildsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out awscb.BatchGetBuildsOutput
	for _, id := range in.Ids {
		if b, ok := f.builds[id]; ok {
			out.Builds = append(out.Builds, b)
		}
	}
	return &out, nil
}

func (f *fakeAPI) ListBuildsForProject(ctx context.Context, in *awscb.ListBuildsForProjectInput, _ ...func(*awscb.Options)) (*awscb.ListBuildsForProjectOutput, error) {
	return &awscb.ListBuildsForProjectOutput{Ids: f.project[aws.ToString(in.ProjectName)]}, nil
}

func drain(t *testing.T, res resolog.Resolution) []resolog.Source {
	t.Helper()
	var got []resolog.Source
	timeout := time.After(2 * time.Second)
	for {
		select {
		case s, ok := <-res.Sources:
			if !ok {
				return got
			}
			got = append(got, s)
		case <-timeout:
			t.Fatal("timed out draining sources")
		}
	}
}

func TestWithPollInterval(t *testing.T) {
	api := &fakeAPI{}
	if r := New(api, WithPollInterval(7*time.Millisecond)); r.pollInterval != 7*time.Millisecond {
		t.Errorf("pollInterval = %v, want 7ms", r.pollInterval)
	}
	if r := New(api, WithPollInterval(0)); r.pollInterval != defaultPollInterval {
		t.Errorf("pollInterval = %v, want default %v", r.pollInterval, defaultPollInterval)
	}
}

func TestIsBuildRef(t *testing.T) {
	cases := map[string]bool{
		"my-project:abc-uuid":                       true,
		"arn:aws:codebuild:us-east-1:1:build/p:abc": true,
		"my-project": false,
	}
	for ref, want := range cases {
		if got := isBuildRef(ref); got != want {
			t.Errorf("isBuildRef(%q) = %v, want %v", ref, got, want)
		}
	}
}

func TestResolveByBuildID(t *testing.T) {
	api := &fakeAPI{}
	api.setBuild("proj:abc", types.Build{
		Id:            aws.String("proj:abc"),
		ProjectName:   aws.String("proj"),
		BuildComplete: true,
		Logs: &types.LogsLocation{
			GroupName:  aws.String("/aws/codebuild/proj"),
			StreamName: aws.String("abc"),
		},
	})

	res, err := New(api).Resolve(context.Background(), "proj:abc")
	if err != nil {
		t.Fatal(err)
	}
	got := drain(t, res)
	if len(got) != 1 {
		t.Fatalf("got %d sources, want 1: %+v", len(got), got)
	}
	if got[0].LogGroup != "/aws/codebuild/proj" || got[0].LogStream != "abc" || got[0].Label != "cb/proj" {
		t.Errorf("source = %+v", got[0])
	}
	select {
	case <-res.Done:
	case <-time.After(time.Second):
		t.Fatal("Done not closed for a complete build")
	}
}

func TestResolveByProjectNameTakesMostRecent(t *testing.T) {
	api := &fakeAPI{project: map[string][]string{"proj": {"proj:newest", "proj:older"}}}
	api.setBuild("proj:newest", types.Build{
		Id: aws.String("proj:newest"), ProjectName: aws.String("proj"), BuildComplete: true,
		Logs: &types.LogsLocation{GroupName: aws.String("/aws/codebuild/proj"), StreamName: aws.String("newest")},
	})
	api.setBuild("proj:older", types.Build{
		Id: aws.String("proj:older"), ProjectName: aws.String("proj"), BuildComplete: true,
		Logs: &types.LogsLocation{GroupName: aws.String("/aws/codebuild/proj"), StreamName: aws.String("older")},
	})

	res, err := New(api).Resolve(context.Background(), "proj")
	if err != nil {
		t.Fatal(err)
	}
	got := drain(t, res)
	if len(got) != 1 || got[0].LogStream != "newest" {
		t.Fatalf("got %+v, want the most recent build's stream", got)
	}
}

func TestResolveNoProjectBuildsErrors(t *testing.T) {
	api := &fakeAPI{project: map[string][]string{}}
	if _, err := New(api).Resolve(context.Background(), "empty-project"); err == nil {
		t.Fatal("expected error for a project with no builds")
	}
}

func TestResolveNoLogsConfiguredErrors(t *testing.T) {
	// A build in progress with no Logs yet should not error immediately; once
	// it completes with still no Logs, the resolver simply emits nothing
	// (there is nothing to tail). Resolve itself only errors on lookup
	// failure, per the batch/ecs pattern; "no logs" surfaces as zero sources.
	api := &fakeAPI{}
	api.setBuild("proj:nologs", types.Build{
		Id: aws.String("proj:nologs"), ProjectName: aws.String("proj"), BuildComplete: true,
	})
	res, err := New(api).Resolve(context.Background(), "proj:nologs")
	if err != nil {
		t.Fatal(err)
	}
	got := drain(t, res)
	if len(got) != 0 {
		t.Fatalf("got %+v, want no sources when Logs is unset", got)
	}
	select {
	case <-res.Done:
	case <-time.After(time.Second):
		t.Fatal("Done not closed for a complete build")
	}
}

func TestResolveNotFoundErrors(t *testing.T) {
	api := &fakeAPI{}
	if _, err := New(api).Resolve(context.Background(), "proj:missing"); err == nil {
		t.Fatal("expected error for a missing build")
	}
}

// TestResolvePollsUntilComplete proves the resolver polls BatchGetBuilds for a
// still-running build, emitting the source once logs appear and closing Done
// only once BuildComplete is true — status-driven, not log-silence-driven.
func TestResolvePollsUntilComplete(t *testing.T) {
	api := &fakeAPI{}
	api.setBuild("proj:running", types.Build{
		Id: aws.String("proj:running"), ProjectName: aws.String("proj"), BuildComplete: false,
	})

	r := New(api, WithPollInterval(5*time.Millisecond))
	res, err := r.Resolve(context.Background(), "proj:running")
	if err != nil {
		t.Fatal(err)
	}

	// Confirm it does not complete prematurely.
	select {
	case <-res.Done:
		t.Fatal("Done closed before the build completed")
	case <-time.After(20 * time.Millisecond):
	}

	// Logs become addressable, then the build completes.
	api.setBuild("proj:running", types.Build{
		Id: aws.String("proj:running"), ProjectName: aws.String("proj"), BuildComplete: false,
		Logs: &types.LogsLocation{GroupName: aws.String("/aws/codebuild/proj"), StreamName: aws.String("s1")},
	})
	time.Sleep(15 * time.Millisecond)
	api.setBuild("proj:running", types.Build{
		Id: aws.String("proj:running"), ProjectName: aws.String("proj"), BuildComplete: true,
		Logs: &types.LogsLocation{GroupName: aws.String("/aws/codebuild/proj"), StreamName: aws.String("s1")},
	})

	got := drain(t, res)
	if len(got) != 1 || got[0].LogStream != "s1" {
		t.Fatalf("got %+v, want one source once logs appear", got)
	}
	select {
	case <-res.Done:
	case <-time.After(time.Second):
		t.Fatal("Done not closed once BuildComplete became true")
	}
}

func TestList(t *testing.T) {
	api := &fakeAPI{project: map[string][]string{"proj": {"proj:a", "proj:b"}}}
	api.setBuild("proj:a", types.Build{Id: aws.String("proj:a"), BuildStatus: types.StatusTypeSucceeded})
	api.setBuild("proj:b", types.Build{Id: aws.String("proj:b"), BuildStatus: types.StatusTypeInProgress})

	refs, err := New(api).List(context.Background(), "proj")
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 2 {
		t.Fatalf("refs = %+v", refs)
	}
	if _, err := New(api).List(context.Background(), ""); err == nil {
		t.Fatal("expected error for empty project filter")
	}
}

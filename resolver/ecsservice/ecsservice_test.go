package ecsservice

import (
	"context"
	"sync"
	"testing"
	"time"

	awsecs "github.com/aws/aws-sdk-go-v2/service/ecs"
	"github.com/aws/aws-sdk-go-v2/service/ecs/types"

	"github.com/tawAsh1/resolog"
)

// fakeAPI answers ListTasks from a map of desired-status -> task arns, and
// ListServices from a fixed slice. tasksByStatus can be mutated between
// sweeps (guarded by mu) to simulate replacement tasks appearing. Every
// ListTasks call's desired status is recorded, in order, so tests can assert
// which sweeps looked at STOPPED tasks.
type fakeAPI struct {
	mu            sync.Mutex
	tasksByStatus map[types.DesiredStatus][]string
	listCalls     []types.DesiredStatus
	services      []string
}

func (f *fakeAPI) setTasks(status types.DesiredStatus, arns []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.tasksByStatus == nil {
		f.tasksByStatus = map[types.DesiredStatus][]string{}
	}
	f.tasksByStatus[status] = arns
}

func (f *fakeAPI) calls() []types.DesiredStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]types.DesiredStatus, len(f.listCalls))
	copy(out, f.listCalls)
	return out
}

func (f *fakeAPI) ListTasks(ctx context.Context, in *awsecs.ListTasksInput, _ ...func(*awsecs.Options)) (*awsecs.ListTasksOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls = append(f.listCalls, in.DesiredStatus)
	return &awsecs.ListTasksOutput{TaskArns: f.tasksByStatus[in.DesiredStatus]}, nil
}

func (f *fakeAPI) ListServices(ctx context.Context, in *awsecs.ListServicesInput, _ ...func(*awsecs.Options)) (*awsecs.ListServicesOutput, error) {
	return &awsecs.ListServicesOutput{ServiceArns: f.services}, nil
}

// fakeECS is a stand-in delegate Resolver: it records every task ARN it was
// asked to resolve and returns one source per ARN.
type fakeECS struct {
	mu       sync.Mutex
	resolved []string
}

func (f *fakeECS) Scheme() string { return "ecs-task" }
func (f *fakeECS) Resolve(ctx context.Context, ref string) (resolog.Resolution, error) {
	f.mu.Lock()
	f.resolved = append(f.resolved, ref)
	f.mu.Unlock()

	src := make(chan resolog.Source, 1)
	src <- resolog.Source{Key: "ecs:" + ref, Label: "ecs/app", LogGroup: "/ecs/g", LogStream: ref}
	close(src)
	return resolog.Resolution{Sources: src}, nil
}

func (f *fakeECS) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.resolved))
	copy(out, f.resolved)
	return out
}

func collectFor(t *testing.T, res resolog.Resolution, d time.Duration) map[string]resolog.Source {
	t.Helper()
	got := map[string]resolog.Source{}
	timeout := time.After(d)
	for {
		select {
		case s, ok := <-res.Sources:
			if !ok {
				return got
			}
			got[s.Key] = s
		case <-timeout:
			return got
		}
	}
}

func TestParseServiceRef(t *testing.T) {
	cases := []struct {
		ref, cluster, service string
		wantErr               bool
	}{
		{ref: "prod/my-svc", cluster: "prod", service: "my-svc"},
		{ref: "arn:aws:ecs:us-east-1:111:service/prod/my-svc", cluster: "prod", service: "my-svc"},
		{ref: "arn:aws:ecs:us-east-1:111:task/prod/abc", wantErr: true},
		{ref: "no-slash-here", wantErr: true},
	}
	for _, c := range cases {
		cluster, service, err := parseServiceRef(c.ref)
		if c.wantErr {
			if err == nil {
				t.Errorf("parseServiceRef(%q): expected error", c.ref)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseServiceRef(%q): unexpected error: %v", c.ref, err)
			continue
		}
		if cluster != c.cluster || service != c.service {
			t.Errorf("parseServiceRef(%q) = (%q, %q), want (%q, %q)", c.ref, cluster, service, c.cluster, c.service)
		}
	}
}

func TestResolveNoECSResolverErrors(t *testing.T) {
	api := &fakeAPI{}
	if _, err := New(api).Resolve(context.Background(), "prod/my-svc"); err == nil {
		t.Fatal("expected error without an ecs resolver configured")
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

func TestResolveDelegatesRunningAndStoppedTasks(t *testing.T) {
	api := &fakeAPI{}
	api.setTasks(types.DesiredStatusRunning, []string{"arn:aws:ecs:us-east-1:1:task/prod/t1"})
	api.setTasks(types.DesiredStatusStopped, []string{"arn:aws:ecs:us-east-1:1:task/prod/t2"})

	fe := &fakeECS{}
	r := New(api, WithECSResolver(fe), WithPollInterval(5*time.Millisecond))
	res, err := r.Resolve(context.Background(), "prod/my-svc")
	if err != nil {
		t.Fatal(err)
	}

	// The running task arrives on the first sweep; the stopped one only from
	// the second sweep onward (the first skips STOPPED, see below).
	got := collectFor(t, res, 200*time.Millisecond)
	if _, ok := got["ecs:arn:aws:ecs:us-east-1:1:task/prod/t1"]; !ok {
		t.Errorf("missing source for running task: %+v", got)
	}
	if _, ok := got["ecs:arn:aws:ecs:us-east-1:1:task/prod/t2"]; !ok {
		t.Errorf("missing source for stopped task: %+v", got)
	}
}

// TestResolveSkipsStoppedBacklogOnFirstSweep proves the first sweep never
// issues a STOPPED ListTasks call — ECS retains stopped tasks for about an
// hour, and delegating that backlog up front would tail dozens of dead tasks'
// old logs — while a task that only ever appears in the STOPPED sweep is
// still picked up (exactly once) from the second sweep onward.
func TestResolveSkipsStoppedBacklogOnFirstSweep(t *testing.T) {
	const arn = "arn:aws:ecs:us-east-1:1:task/prod/died-fast"
	api := &fakeAPI{}
	api.setTasks(types.DesiredStatusStopped, []string{arn})

	fe := &fakeECS{}
	r := New(api, WithECSResolver(fe), WithPollInterval(5*time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	res, err := r.Resolve(ctx, "prod/my-svc")
	if err != nil {
		t.Fatal(err)
	}

	got := collectFor(t, res, 200*time.Millisecond)
	if _, ok := got["ecs:"+arn]; !ok {
		t.Fatalf("stopped-only task not picked up on a later sweep: %+v", got)
	}

	// Call order proves the first sweep was RUNNING-only: had it swept STOPPED
	// the second recorded call would be STOPPED, not the next sweep's RUNNING.
	calls := api.calls()
	if len(calls) < 3 {
		t.Fatalf("expected at least 3 ListTasks calls, got %v", calls)
	}
	if calls[0] != types.DesiredStatusRunning || calls[1] != types.DesiredStatusRunning {
		t.Errorf("first sweep must not issue a STOPPED ListTasks call; statuses = %v", calls[:3])
	}

	count := 0
	for _, a := range fe.seen() {
		if a == arn {
			count++
		}
	}
	if count != 1 {
		t.Errorf("stopped-only task delegated %d times, want 1", count)
	}
}

// TestResolveDedupsAcrossSweeps proves a task seen on an earlier poll sweep is
// not re-delegated on a later sweep.
func TestResolveDedupsAcrossSweeps(t *testing.T) {
	api := &fakeAPI{}
	api.setTasks(types.DesiredStatusRunning, []string{"arn:aws:ecs:us-east-1:1:task/prod/t1"})

	fe := &fakeECS{}
	r := New(api, WithECSResolver(fe), WithPollInterval(5*time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	res, err := r.Resolve(ctx, "prod/my-svc")
	if err != nil {
		t.Fatal(err)
	}

	collectFor(t, res, 60*time.Millisecond)

	seen := fe.seen()
	count := 0
	for _, arn := range seen {
		if arn == "arn:aws:ecs:us-east-1:1:task/prod/t1" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("task delegated %d times across sweeps, want 1: %v", count, seen)
	}
}

// TestResolvePicksUpReplacementTasks proves a task that appears after the
// first sweep (a rolling-deploy replacement) is picked up on a later poll.
func TestResolvePicksUpReplacementTasks(t *testing.T) {
	api := &fakeAPI{}
	fe := &fakeECS{}
	r := New(api, WithECSResolver(fe), WithPollInterval(5*time.Millisecond))
	res, err := r.Resolve(context.Background(), "prod/my-svc")
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(10 * time.Millisecond)
	api.setTasks(types.DesiredStatusRunning, []string{"arn:aws:ecs:us-east-1:1:task/prod/replacement"})

	got := collectFor(t, res, 200*time.Millisecond)
	if _, ok := got["ecs:arn:aws:ecs:us-east-1:1:task/prod/replacement"]; !ok {
		t.Errorf("missing source for replacement task: %+v", got)
	}
}

func TestResolveDoneIsNil(t *testing.T) {
	api := &fakeAPI{}
	fe := &fakeECS{}
	res, err := New(api, WithECSResolver(fe)).Resolve(context.Background(), "prod/my-svc")
	if err != nil {
		t.Fatal(err)
	}
	if res.Done != nil {
		t.Error("Done must be nil: a service is never terminal")
	}
}

func TestList(t *testing.T) {
	api := &fakeAPI{services: []string{
		"arn:aws:ecs:us-east-1:1:service/prod/web",
		"arn:aws:ecs:us-east-1:1:service/prod/worker",
	}}
	refs, err := New(api).List(context.Background(), "prod")
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 2 || refs[0].Ref != "prod/web" || refs[1].Ref != "prod/worker" {
		t.Fatalf("refs = %+v", refs)
	}
	if _, err := New(api).List(context.Background(), ""); err == nil {
		t.Fatal("expected error for empty cluster filter")
	}
}

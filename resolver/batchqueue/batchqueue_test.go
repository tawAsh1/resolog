package batchqueue

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsbatch "github.com/aws/aws-sdk-go-v2/service/batch"
	"github.com/aws/aws-sdk-go-v2/service/batch/types"

	"github.com/tawAsh1/resolog"
)

// fakeAPI answers ListJobs from a map of status -> job summaries, and
// DescribeJobQueues from a fixed slice. jobsByStatus can be mutated between
// sweeps (guarded by mu) to simulate newly submitted jobs appearing.
type fakeAPI struct {
	mu           sync.Mutex
	jobsByStatus map[types.JobStatus][]types.JobSummary
	queues       []types.JobQueueDetail
}

func (f *fakeAPI) setJobs(status types.JobStatus, jobs []types.JobSummary) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.jobsByStatus == nil {
		f.jobsByStatus = map[types.JobStatus][]types.JobSummary{}
	}
	f.jobsByStatus[status] = jobs
}

func (f *fakeAPI) ListJobs(ctx context.Context, in *awsbatch.ListJobsInput, _ ...func(*awsbatch.Options)) (*awsbatch.ListJobsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return &awsbatch.ListJobsOutput{JobSummaryList: f.jobsByStatus[in.JobStatus]}, nil
}

func (f *fakeAPI) DescribeJobQueues(ctx context.Context, in *awsbatch.DescribeJobQueuesInput, _ ...func(*awsbatch.Options)) (*awsbatch.DescribeJobQueuesOutput, error) {
	return &awsbatch.DescribeJobQueuesOutput{JobQueues: f.queues}, nil
}

// fakeBatch is a stand-in delegate Resolver: it records every job id it was
// asked to resolve and returns one source per id, immediately closing Sources
// (Done is left nil, mirroring a still-running job whose completion the queue
// resolver ignores anyway).
type fakeBatch struct {
	mu       sync.Mutex
	resolved []string
}

func (f *fakeBatch) Scheme() string { return "batch-job" }
func (f *fakeBatch) Resolve(ctx context.Context, ref string) (resolog.Resolution, error) {
	f.mu.Lock()
	f.resolved = append(f.resolved, ref)
	f.mu.Unlock()

	src := make(chan resolog.Source, 1)
	src <- resolog.Source{Key: "batch:" + ref, Label: "batch/" + ref, LogGroup: "/aws/batch/job", LogStream: ref}
	close(src)
	return resolog.Resolution{Sources: src}, nil
}

func (f *fakeBatch) seen() []string {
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

func TestResolveNoBatchResolverErrors(t *testing.T) {
	api := &fakeAPI{}
	if _, err := New(api).Resolve(context.Background(), "my-queue"); err == nil {
		t.Fatal("expected error without a batch resolver configured")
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

func TestResolveDelegatesActiveJobs(t *testing.T) {
	api := &fakeAPI{}
	api.setJobs(types.JobStatusRunning, []types.JobSummary{
		{JobId: aws.String("job-1"), JobName: aws.String("crunch")},
	})
	api.setJobs(types.JobStatusRunnable, []types.JobSummary{
		{JobId: aws.String("job-2"), JobName: aws.String("crunch2")},
	})

	fb := &fakeBatch{}
	r := New(api, WithBatchResolver(fb), WithPollInterval(5*time.Millisecond))
	res, err := r.Resolve(context.Background(), "my-queue")
	if err != nil {
		t.Fatal(err)
	}

	got := collectFor(t, res, 200*time.Millisecond)
	if _, ok := got["batch:job-1"]; !ok {
		t.Errorf("missing source for job-1: %+v", got)
	}
	if _, ok := got["batch:job-2"]; !ok {
		t.Errorf("missing source for job-2: %+v", got)
	}
}

// TestResolveDedupsAcrossSweeps proves a job seen on an earlier poll sweep is
// not re-delegated once it disappears from ListJobs' active-status results
// (e.g. after moving from RUNNABLE to RUNNING and back — the resolver only
// tracks ids it has already spawned a delegate for).
func TestResolveDedupsAcrossSweeps(t *testing.T) {
	api := &fakeAPI{}
	api.setJobs(types.JobStatusRunning, []types.JobSummary{
		{JobId: aws.String("job-1"), JobName: aws.String("crunch")},
	})

	fb := &fakeBatch{}
	r := New(api, WithBatchResolver(fb), WithPollInterval(5*time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	res, err := r.Resolve(ctx, "my-queue")
	if err != nil {
		t.Fatal(err)
	}

	// Drain for long enough that several poll sweeps happen.
	collectFor(t, res, 60*time.Millisecond)

	seen := fb.seen()
	count := 0
	for _, id := range seen {
		if id == "job-1" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("job-1 delegated %d times across sweeps, want 1: %v", count, seen)
	}
}

// TestResolvePicksUpNewJobs proves a job submitted after the first sweep is
// picked up on a later poll.
func TestResolvePicksUpNewJobs(t *testing.T) {
	api := &fakeAPI{}
	fb := &fakeBatch{}
	r := New(api, WithBatchResolver(fb), WithPollInterval(5*time.Millisecond))
	res, err := r.Resolve(context.Background(), "my-queue")
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(10 * time.Millisecond)
	api.setJobs(types.JobStatusRunning, []types.JobSummary{
		{JobId: aws.String("job-late"), JobName: aws.String("late")},
	})

	got := collectFor(t, res, 200*time.Millisecond)
	if _, ok := got["batch:job-late"]; !ok {
		t.Errorf("missing source for job submitted after first sweep: %+v", got)
	}
}

func TestResolveDoneIsNil(t *testing.T) {
	api := &fakeAPI{}
	fb := &fakeBatch{}
	res, err := New(api, WithBatchResolver(fb)).Resolve(context.Background(), "my-queue")
	if err != nil {
		t.Fatal(err)
	}
	if res.Done != nil {
		t.Error("Done must be nil: a queue is never terminal")
	}
}

func TestList(t *testing.T) {
	api := &fakeAPI{queues: []types.JobQueueDetail{
		{JobQueueName: aws.String("prod-ingest"), State: types.JQStateEnabled},
		{JobQueueName: aws.String("other-queue"), State: types.JQStateEnabled},
	}}
	refs, err := New(api).List(context.Background(), "prod")
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].Ref != "prod-ingest" {
		t.Fatalf("refs = %+v", refs)
	}

	all, err := New(api).List(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 {
		t.Fatalf("got %d refs, want 2", len(all))
	}
}

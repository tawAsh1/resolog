// Package batchqueue resolves an AWS Batch job queue into the log sources of
// every job currently active in it — submitted, waiting, or running — tailing
// them all together and picking up newly submitted jobs as they arrive.
//
// Unlike a single job or execution, a queue has no terminal state: work keeps
// arriving indefinitely, so Done is always nil. Discovery is driven by polling
// ListJobs across the active statuses and delegating each job id to a
// resolver/batch-style Resolver (WithBatchResolver), which handles the
// per-job/array-child log stream discovery and its own terminal polling.
package batchqueue

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsbatch "github.com/aws/aws-sdk-go-v2/service/batch"
	"github.com/aws/aws-sdk-go-v2/service/batch/types"

	"github.com/tawAsh1/resolog"
)

// Scheme is the reference scheme this Resolver handles. A reference is a job
// queue name or ARN: "batch-queue:<queue>".
const Scheme = "batch-queue"

const defaultPollInterval = 3 * time.Second

// activeStatuses are the statuses worth tailing: a job in any of these will
// eventually produce (or is producing) log output. ListJobs accepts only one
// status filter per call, so a sweep issues one call per status.
var activeStatuses = []types.JobStatus{
	types.JobStatusSubmitted,
	types.JobStatusPending,
	types.JobStatusRunnable,
	types.JobStatusStarting,
	types.JobStatusRunning,
}

// API is the slice of the AWS Batch client this resolver needs. The real
// *batch.Client satisfies it.
type API interface {
	DescribeJobQueues(ctx context.Context, in *awsbatch.DescribeJobQueuesInput, optFns ...func(*awsbatch.Options)) (*awsbatch.DescribeJobQueuesOutput, error)
	ListJobs(ctx context.Context, in *awsbatch.ListJobsInput, optFns ...func(*awsbatch.Options)) (*awsbatch.ListJobsOutput, error)
}

// Option configures a Resolver.
type Option func(*Resolver)

// WithBatchResolver wires a resolver/batch-style delegate. Its reference is a
// Batch job id. Required: without it Resolve always errors, since this package
// only enumerates the queue, it does not resolve job log sources itself.
func WithBatchResolver(batch resolog.Resolver) Option {
	return func(r *Resolver) { r.batch = batch }
}

// WithPollInterval sets how often the queue is re-swept for newly submitted
// jobs. Values <= 0 are ignored. Defaults to 3s.
func WithPollInterval(d time.Duration) Option {
	return func(r *Resolver) {
		if d > 0 {
			r.pollInterval = d
		}
	}
}

// Resolver resolves a Batch job queue into the log sources of its active jobs.
type Resolver struct {
	api          API
	batch        resolog.Resolver
	pollInterval time.Duration
}

// New builds a batchqueue Resolver from an AWS Batch client. Pass
// WithBatchResolver to actually enable Resolve.
func New(api API, opts ...Option) *Resolver {
	r := &Resolver{api: api, pollInterval: defaultPollInterval}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Scheme implements resolog.Resolver.
func (r *Resolver) Scheme() string { return Scheme }

// Resolve implements resolog.Resolver. ref is a job queue name or ARN. It
// polls the queue's active jobs on an interval, delegating each newly seen job
// id to the configured batch resolver. Done is always nil: a queue is never
// terminal, so following runs until the caller cancels the context.
func (r *Resolver) Resolve(ctx context.Context, ref string) (resolog.Resolution, error) {
	if r.batch == nil {
		return resolog.Resolution{}, fmt.Errorf("batchqueue: no batch resolver configured (use WithBatchResolver)")
	}

	sources := make(chan resolog.Source)
	go func() {
		defer close(sources)
		var subwg sync.WaitGroup
		defer subwg.Wait()

		seen := map[string]bool{}
		for {
			ids, err := r.activeJobIDs(ctx, ref)
			if err == nil {
				for _, id := range ids {
					if seen[id] {
						continue
					}
					seen[id] = true
					subwg.Add(1)
					go func(id string) {
						defer subwg.Done()
						r.pumpDelegate(ctx, id, sources)
					}(id)
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(r.pollInterval):
			}
		}
	}()

	return resolog.Resolution{Sources: sources, Done: nil}, nil
}

// pumpDelegate resolves id through the batch delegate and forwards its sources
// into out. The delegate's own Done is ignored: the queue never reaches a
// terminal state, so a single job's completion does not end the tail.
func (r *Resolver) pumpDelegate(ctx context.Context, id string, out chan<- resolog.Source) {
	res, err := r.batch.Resolve(ctx, id)
	if err != nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case s, ok := <-res.Sources:
			if !ok {
				return
			}
			select {
			case out <- s:
			case <-ctx.Done():
				return
			}
		}
	}
}

// activeJobIDs lists the job ids currently in one of activeStatuses, paging
// each status's results.
func (r *Resolver) activeJobIDs(ctx context.Context, queue string) ([]string, error) {
	var ids []string
	for _, status := range activeStatuses {
		var token *string
		for {
			out, err := r.api.ListJobs(ctx, &awsbatch.ListJobsInput{
				JobQueue:  aws.String(queue),
				JobStatus: status,
				NextToken: token,
			})
			if err != nil {
				return nil, err
			}
			for _, j := range out.JobSummaryList {
				ids = append(ids, aws.ToString(j.JobId))
			}
			if out.NextToken == nil {
				break
			}
			token = out.NextToken
		}
	}
	return ids, nil
}

// List implements resolog.Lister, enumerating job queues whose name starts
// with filter (empty filter lists all). Resolve then takes one of the returned
// queue names.
func (r *Resolver) List(ctx context.Context, filter string) ([]resolog.ResourceRef, error) {
	var refs []resolog.ResourceRef
	var token *string
	for {
		out, err := r.api.DescribeJobQueues(ctx, &awsbatch.DescribeJobQueuesInput{NextToken: token})
		if err != nil {
			return nil, err
		}
		for _, q := range out.JobQueues {
			name := aws.ToString(q.JobQueueName)
			if filter != "" && !strings.HasPrefix(name, filter) {
				continue
			}
			refs = append(refs, resolog.ResourceRef{
				Scheme: Scheme,
				Ref:    name,
				Label:  name,
				Status: string(q.State),
			})
		}
		if out.NextToken == nil {
			return refs, nil
		}
		token = out.NextToken
	}
}

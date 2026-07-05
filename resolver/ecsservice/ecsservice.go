// Package ecsservice resolves an ECS service into the log sources of its
// tasks, tailing them all together and picking up replacement tasks as rolling
// deploys cycle them.
//
// A service has no terminal state — even scaled to zero it could receive new
// tasks at any time — so Done is always nil. Discovery is driven by polling
// ListTasks for the service and delegating each task ARN to a
// resolver/ecs-style Resolver (WithECSResolver), which handles the per-task,
// per-container log stream discovery and its own terminal polling.
package ecsservice

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsecs "github.com/aws/aws-sdk-go-v2/service/ecs"
	"github.com/aws/aws-sdk-go-v2/service/ecs/types"

	"github.com/tawAsh1/resolog"
)

// Scheme is the reference scheme this Resolver handles. A reference is
// "<cluster>/<service>" or a service ARN:
// "ecs-service:<cluster>/<service>".
const Scheme = "ecs-service"

const defaultPollInterval = 3 * time.Second

// API is the slice of the ECS client this resolver needs. The real
// *ecs.Client satisfies it.
type API interface {
	ListServices(ctx context.Context, in *awsecs.ListServicesInput, optFns ...func(*awsecs.Options)) (*awsecs.ListServicesOutput, error)
	ListTasks(ctx context.Context, in *awsecs.ListTasksInput, optFns ...func(*awsecs.Options)) (*awsecs.ListTasksOutput, error)
}

// Option configures a Resolver.
type Option func(*Resolver)

// WithECSResolver wires a resolver/ecs-style delegate for each task in the
// service. Required: without it Resolve always errors, since this package only
// enumerates the service's tasks, it does not resolve their log sources
// itself.
func WithECSResolver(ecs resolog.Resolver) Option {
	return func(r *Resolver) { r.ecs = ecs }
}

// WithPollInterval sets how often the service is re-swept for replacement
// tasks (rolling deploys, scaling events). Values <= 0 are ignored. Defaults
// to 3s.
func WithPollInterval(d time.Duration) Option {
	return func(r *Resolver) {
		if d > 0 {
			r.pollInterval = d
		}
	}
}

// Resolver resolves an ECS service into the log sources of its tasks.
type Resolver struct {
	api          API
	ecs          resolog.Resolver
	pollInterval time.Duration
}

// New builds an ecsservice Resolver from an ECS client. Pass WithECSResolver
// to actually enable Resolve.
func New(api API, opts ...Option) *Resolver {
	r := &Resolver{api: api, pollInterval: defaultPollInterval}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Scheme implements resolog.Resolver.
func (r *Resolver) Scheme() string { return Scheme }

// Resolve implements resolog.Resolver. ref is "<cluster>/<service>" or a
// service ARN. It polls the service's tasks, delegating each newly seen task
// ARN to the configured ecs resolver. The first sweep covers RUNNING tasks
// only; STOPPED tasks are swept from the second iteration onward, which still
// catches a task that starts and dies between sweeps without tailing the
// hour-long backlog of dead tasks ECS retains (see taskARNs). Done is always
// nil: a service is never terminal, so following runs until the caller
// cancels the context.
func (r *Resolver) Resolve(ctx context.Context, ref string) (resolog.Resolution, error) {
	if r.ecs == nil {
		return resolog.Resolution{}, fmt.Errorf("ecsservice: no ecs resolver configured (use WithECSResolver)")
	}
	cluster, service, err := parseServiceRef(ref)
	if err != nil {
		return resolog.Resolution{}, err
	}

	sources := make(chan resolog.Source)
	go func() {
		defer close(sources)
		var subwg sync.WaitGroup
		defer subwg.Wait()

		seen := map[string]bool{}
		includeStopped := false
		for {
			arns, err := r.taskARNs(ctx, cluster, service, includeStopped)
			includeStopped = true
			if err == nil {
				for _, arn := range arns {
					if seen[arn] {
						continue
					}
					seen[arn] = true
					subwg.Add(1)
					go func(arn string) {
						defer subwg.Done()
						r.pumpDelegate(ctx, arn, sources)
					}(arn)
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

// pumpDelegate resolves arn through the ecs delegate and forwards its sources
// into out. The delegate's own Done is ignored: the service never reaches a
// terminal state, so one task's completion does not end the tail.
func (r *Resolver) pumpDelegate(ctx context.Context, arn string, out chan<- resolog.Source) {
	res, err := r.ecs.Resolve(ctx, arn)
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

// taskARNs lists the service's task ARNs. RUNNING desired-status is always
// swept; STOPPED only when includeStopped is set. ECS retains stopped tasks
// for about an hour, so sweeping STOPPED on the very first pass would delegate
// every dead task from the past hour — right after a rolling deploy that is
// dozens of stale tasks, each becoming a tail session, flooding the output
// with old logs (and slamming into the StartLiveTail session cap). Skipping
// STOPPED on the first sweep drops that backlog while later sweeps still pick
// up a task that started and died between polls.
func (r *Resolver) taskARNs(ctx context.Context, cluster, service string, includeStopped bool) ([]string, error) {
	statuses := []types.DesiredStatus{types.DesiredStatusRunning}
	if includeStopped {
		statuses = append(statuses, types.DesiredStatusStopped)
	}
	var arns []string
	for _, status := range statuses {
		var token *string
		for {
			out, err := r.api.ListTasks(ctx, &awsecs.ListTasksInput{
				Cluster:       aws.String(cluster),
				ServiceName:   aws.String(service),
				DesiredStatus: status,
				NextToken:     token,
			})
			if err != nil {
				return nil, err
			}
			arns = append(arns, out.TaskArns...)
			if out.NextToken == nil {
				break
			}
			token = out.NextToken
		}
	}
	return arns, nil
}

// parseServiceRef splits a reference into cluster and service name. Accepts
// "<cluster>/<service>" or a service ARN:
// arn:aws:ecs:region:account:service/<cluster>/<service>.
func parseServiceRef(ref string) (cluster, service string, err error) {
	if strings.HasPrefix(ref, "arn:") {
		p := strings.SplitN(ref, ":", 6)
		if len(p) != 6 {
			return "", "", fmt.Errorf("ecsservice: malformed ARN %q", ref)
		}
		resource := strings.TrimPrefix(p[5], "service/")
		if resource == p[5] {
			return "", "", fmt.Errorf("ecsservice: not a service ARN: %q", ref)
		}
		seg := strings.SplitN(resource, "/", 2)
		if len(seg) != 2 {
			return "", "", fmt.Errorf("ecsservice: malformed service ARN %q", ref)
		}
		return seg[0], seg[1], nil
	}
	i := strings.Index(ref, "/")
	if i < 0 {
		return "", "", fmt.Errorf("ecsservice: ref %q must be \"<cluster>/<service>\" or a service ARN", ref)
	}
	return ref[:i], ref[i+1:], nil
}

// List implements resolog.Lister. filter is a cluster name; it returns the
// services defined in that cluster. Resolve then takes "<cluster>/<service>".
func (r *Resolver) List(ctx context.Context, filter string) ([]resolog.ResourceRef, error) {
	if filter == "" {
		return nil, fmt.Errorf("ecs-service list needs a cluster as the filter")
	}
	var refs []resolog.ResourceRef
	var token *string
	for {
		out, err := r.api.ListServices(ctx, &awsecs.ListServicesInput{
			Cluster:   aws.String(filter),
			NextToken: token,
		})
		if err != nil {
			return nil, err
		}
		for _, arn := range out.ServiceArns {
			name := serviceName(arn)
			refs = append(refs, resolog.ResourceRef{
				Scheme: Scheme,
				Ref:    filter + "/" + name,
				Label:  name,
			})
		}
		if out.NextToken == nil {
			return refs, nil
		}
		token = out.NextToken
	}
}

// serviceName returns the trailing name segment of a service ARN (or name).
func serviceName(s string) string {
	if i := strings.LastIndex(s, "/"); i >= 0 {
		return s[i+1:]
	}
	return s
}

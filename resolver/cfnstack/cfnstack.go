// Package cfnstack resolves a CloudFormation stack into the log sources of
// everything in it that logs — "I just deployed this stack, show me all its
// logs." One ListStackResources walk maps resource types:
//
//   - AWS::Logs::LogGroup            -> the group itself
//   - AWS::Lambda::Function          -> /aws/lambda/<name> (the sfn resolver's shape)
//   - AWS::ECS::Service              -> delegated to resolver/ecsservice (WithECSServiceResolver)
//   - AWS::StepFunctions::StateMachine -> its CloudWatch logging destination, if
//     one is configured (WithSFNClient); a machine without logging is skipped
//   - AWS::CloudFormation::Stack     -> recursed into (nested stacks)
//
// The walk runs once — a stack's resource set doesn't churn the way a queue
// does — but delegated ECS services keep polling for replacement tasks, so
// Sources only closes once every delegate is finished (for a live service:
// when the caller cancels). A stack is never terminal, so Done is always nil.
package cfnstack

import (
	"context"
	"fmt"
	"strings"
	"sync"

	awscfn "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	cfntypes "github.com/aws/aws-sdk-go-v2/service/cloudformation/types"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"

	"github.com/tawAsh1/resolog"
)

// Scheme is the reference scheme this Resolver handles. A reference is a stack
// name or stack ARN: "cfn-stack:<name|arn>".
const Scheme = "cfn-stack"

// maxNestingDepth caps nested-stack recursion. The seen set already breaks
// true cycles (stack ids are unique, but a malformed fake or a re-used name
// could alias); the depth cap additionally bounds pathologically deep nesting
// so one bad stack tree cannot turn the walk into thousands of API calls.
const maxNestingDepth = 5

// API is the slice of the CloudFormation client this resolver needs. The real
// *cloudformation.Client satisfies it.
type API interface {
	ListStackResources(ctx context.Context, in *awscfn.ListStackResourcesInput, optFns ...func(*awscfn.Options)) (*awscfn.ListStackResourcesOutput, error)
	ListStacks(ctx context.Context, in *awscfn.ListStacksInput, optFns ...func(*awscfn.Options)) (*awscfn.ListStacksOutput, error)
}

// SFNAPI is the slice of the Step Functions client used to read a state
// machine's logging configuration. The real *sfn.Client satisfies it.
type SFNAPI interface {
	DescribeStateMachine(ctx context.Context, in *awssfn.DescribeStateMachineInput, optFns ...func(*awssfn.Options)) (*awssfn.DescribeStateMachineOutput, error)
}

// Option configures a Resolver.
type Option func(*Resolver)

// WithECSServiceResolver wires a resolver/ecsservice-style delegate for
// AWS::ECS::Service resources. Its reference is a service ARN (which is the
// resource's PhysicalResourceId). Without it, ECS services in the stack are
// skipped.
func WithECSServiceResolver(ecsService resolog.Resolver) Option {
	return func(r *Resolver) { r.ecsService = ecsService }
}

// WithSFNClient enables AWS::StepFunctions::StateMachine handling by supplying
// a Step Functions client to read each machine's logging configuration.
// Without it, state machines in the stack are skipped.
func WithSFNClient(api SFNAPI) Option {
	return func(r *Resolver) { r.sfn = api }
}

// Resolver resolves CloudFormation stacks into log sources.
type Resolver struct {
	api        API
	sfn        SFNAPI
	ecsService resolog.Resolver
}

// New builds a cfnstack Resolver from a CloudFormation client.
func New(api API, opts ...Option) *Resolver {
	r := &Resolver{api: api}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Scheme implements resolog.Resolver.
func (r *Resolver) Scheme() string { return Scheme }

// Resolve implements resolog.Resolver. ref is a stack name or stack ARN. It
// validates the stack up front, then walks its resources (and nested stacks)
// on a goroutine, emitting one Source per loggable resource and delegating
// ECS services to the configured ecs-service resolver. Done is always nil: a
// stack is never terminal, so following runs until the caller cancels the
// context.
func (r *Resolver) Resolve(ctx context.Context, ref string) (resolog.Resolution, error) {
	// One up-front page fetch validates the stack exists (a typo'd name should
	// error, not tail nothing); the walk re-pages from the start.
	if _, err := r.api.ListStackResources(ctx, &awscfn.ListStackResourcesInput{StackName: &ref}); err != nil {
		return resolog.Resolution{}, fmt.Errorf("list stack resources: %w", err)
	}

	sources := make(chan resolog.Source)
	go func() {
		var subwg sync.WaitGroup
		w := &walker{
			r:             r,
			out:           sources,
			subwg:         &subwg,
			seen:          map[string]bool{},
			seenDelegated: map[string]bool{},
			seenStacks:    map[string]bool{},
		}
		w.walk(ctx, ref, 0)
		subwg.Wait() // delegated services poll until ctx cancellation
		close(sources)
	}()

	return resolog.Resolution{Sources: sources, Done: nil}, nil
}

// walker carries the walk's shared state: the output channel, the de-dup sets,
// and the WaitGroup tracking delegated resolutions.
type walker struct {
	r             *Resolver
	out           chan<- resolog.Source
	subwg         *sync.WaitGroup
	seen          map[string]bool // emitted source keys
	seenDelegated map[string]bool // delegated ECS service ARNs
	seenStacks    map[string]bool // visited stack names/ids (cycle guard)
}

// walk pages one stack's resources, emitting sources, delegating ECS services,
// and recursing into nested stacks.
func (w *walker) walk(ctx context.Context, stack string, depth int) {
	if depth > maxNestingDepth || w.seenStacks[stack] {
		return
	}
	w.seenStacks[stack] = true

	var token *string
	for {
		page, err := w.r.api.ListStackResources(ctx, &awscfn.ListStackResourcesInput{
			StackName: &stack,
			NextToken: token,
		})
		if err != nil {
			return
		}
		for _, res := range page.StackResourceSummaries {
			pid := deref(res.PhysicalResourceId)
			if pid == "" {
				continue // not yet created
			}
			switch deref(res.ResourceType) {
			case "AWS::Logs::LogGroup":
				w.emit(ctx, groupSource(pid))
			case "AWS::Lambda::Function":
				w.emit(ctx, lambdaSource(pid))
			case "AWS::ECS::Service":
				w.spawnDelegate(ctx, pid)
			case "AWS::StepFunctions::StateMachine":
				if s, ok := w.r.stateMachineSource(ctx, pid); ok {
					w.emit(ctx, s)
				}
			case "AWS::CloudFormation::Stack":
				w.walk(ctx, pid, depth+1)
			}
		}
		if page.NextToken == nil {
			return
		}
		token = page.NextToken
	}
}

// emit sends s unless its key was already emitted or ctx is done.
func (w *walker) emit(ctx context.Context, s resolog.Source) {
	if w.seen[s.Key] {
		return
	}
	w.seen[s.Key] = true
	select {
	case w.out <- s:
	case <-ctx.Done():
	}
}

// spawnDelegate resolves an ECS service ARN through the ecs-service delegate
// on a tracked goroutine, forwarding its sources into out. Nil delegate or
// already-seen ARN is a no-op.
func (w *walker) spawnDelegate(ctx context.Context, arn string) {
	if w.r.ecsService == nil || w.seenDelegated[arn] {
		return
	}
	w.seenDelegated[arn] = true
	w.subwg.Add(1)
	go func() {
		defer w.subwg.Done()
		w.r.pumpDelegate(ctx, arn, w.out)
	}()
}

// pumpDelegate resolves ref through the ecs-service delegate and forwards its
// sources into out. The delegate's Sources never closes (a service polls
// forever), so the pump lives until ctx cancellation — which is fine: the
// stack itself is never terminal either.
func (r *Resolver) pumpDelegate(ctx context.Context, ref string, out chan<- resolog.Source) {
	res, err := r.ecsService.Resolve(ctx, ref)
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

// stateMachineSource reads a state machine's logging configuration and maps
// its CloudWatch destination to a source. A machine without CloudWatch
// logging (or without an sfn client to ask) is skipped, per the per-item-skip
// convention: it simply has no logs to tail.
func (r *Resolver) stateMachineSource(ctx context.Context, arn string) (resolog.Source, bool) {
	if r.sfn == nil {
		return resolog.Source{}, false
	}
	out, err := r.sfn.DescribeStateMachine(ctx, &awssfn.DescribeStateMachineInput{StateMachineArn: &arn})
	if err != nil || out.LoggingConfiguration == nil {
		return resolog.Source{}, false
	}
	for _, d := range out.LoggingConfiguration.Destinations {
		if d.CloudWatchLogsLogGroup == nil {
			continue
		}
		if group := groupFromARN(deref(d.CloudWatchLogsLogGroup.LogGroupArn)); group != "" {
			return groupSource(group), true
		}
	}
	return resolog.Source{}, false
}

// groupSource maps a log group name to a source, shaped like the loggroup
// resolver's output so the same group de-duplicates across resolvers.
func groupSource(group string) resolog.Source {
	return resolog.Source{
		Key:      group,
		Label:    group,
		LogGroup: group,
	}
}

// lambdaSource maps a function name to a source, shaped like the sfn
// resolver's lambdaSource so the same function de-duplicates across resolvers.
func lambdaSource(name string) resolog.Source {
	return resolog.Source{
		Key:      "lambda:" + name,
		Label:    "λ " + name,
		LogGroup: "/aws/lambda/" + name,
	}
}

// groupFromARN extracts the group name from a CloudWatch Logs group ARN
// (arn:partition:logs:region:account:log-group:<name>[:*]).
func groupFromARN(s string) string {
	p := strings.SplitN(s, ":", 7)
	if len(p) < 7 || p[2] != "logs" || p[5] != "log-group" {
		return ""
	}
	return strings.TrimSuffix(p[6], ":*")
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// List implements resolog.Lister, enumerating stacks whose name starts with
// filter (empty filter lists all). Deleted stacks are excluded. Resolve then
// takes one of the returned stack names.
func (r *Resolver) List(ctx context.Context, filter string) ([]resolog.ResourceRef, error) {
	var refs []resolog.ResourceRef
	var token *string
	for {
		out, err := r.api.ListStacks(ctx, &awscfn.ListStacksInput{NextToken: token})
		if err != nil {
			return nil, err
		}
		for _, s := range out.StackSummaries {
			if s.StackStatus == cfntypes.StackStatusDeleteComplete {
				continue
			}
			name := deref(s.StackName)
			if filter != "" && !strings.HasPrefix(name, filter) {
				continue
			}
			ref := resolog.ResourceRef{
				Scheme: Scheme,
				Ref:    name,
				Label:  name,
				Status: string(s.StackStatus),
			}
			if s.CreationTime != nil {
				ref.StartedAt = *s.CreationTime
			}
			refs = append(refs, ref)
		}
		if out.NextToken == nil {
			return refs, nil
		}
		token = out.NextToken
	}
}

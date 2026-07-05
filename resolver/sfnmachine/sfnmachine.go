// Package sfnmachine resolves a Step Functions state machine to the log
// sources of its most recent execution: the newest RUNNING execution if one is
// in flight, else the newest execution overall. It is a thin composite over
// resolver/sfn — resolution work (Lambda/Batch/ECS discovery, Done semantics)
// stays there; this package only picks which execution to hand it.
//
// A required delegate (WithExecutionResolver) does the actual per-execution
// resolution: its Resolution — both Sources and Done — is passed through
// unchanged, so a running execution keeps discovering new sources exactly like
// resolver/sfn does on its own.
package sfnmachine

import (
	"context"
	"fmt"
	"strings"

	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/tawAsh1/resolog"
)

// Scheme is the reference scheme this Resolver handles. A reference is a
// state-machine ARN: "sfn-state-machine:<arn>".
const Scheme = "sfn-state-machine"

// API is the slice of the Step Functions client this resolver needs. The real
// *sfn.Client satisfies it.
type API interface {
	ListExecutions(ctx context.Context, in *awssfn.ListExecutionsInput, optFns ...func(*awssfn.Options)) (*awssfn.ListExecutionsOutput, error)
	ListStateMachines(ctx context.Context, in *awssfn.ListStateMachinesInput, optFns ...func(*awssfn.Options)) (*awssfn.ListStateMachinesOutput, error)
}

// Option configures a Resolver.
type Option func(*Resolver)

// WithExecutionResolver wires the delegate Resolver used to resolve the picked
// execution's ARN (an sfn-execution-style Resolver, i.e. resolver/sfn). It is
// required: without it Resolve always errors, since this package only picks an
// execution, it does not resolve one.
func WithExecutionResolver(execution resolog.Resolver) Option {
	return func(r *Resolver) { r.execution = execution }
}

// Resolver resolves a state machine to its most recent execution's log
// sources.
type Resolver struct {
	api       API
	execution resolog.Resolver
}

// New builds an sfnmachine Resolver from a Step Functions client. Pass
// WithExecutionResolver to actually enable Resolve.
func New(api API, opts ...Option) *Resolver {
	r := &Resolver{api: api}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Scheme implements resolog.Resolver.
func (r *Resolver) Scheme() string { return Scheme }

// Resolve implements resolog.Resolver. ref is a state-machine ARN. It lists
// executions (most recent first), picks the newest RUNNING one if any, else
// the newest overall, and delegates that execution ARN to the configured
// execution resolver — passing its Resolution through unchanged.
func (r *Resolver) Resolve(ctx context.Context, ref string) (resolog.Resolution, error) {
	if r.execution == nil {
		return resolog.Resolution{}, fmt.Errorf("sfnmachine: no execution resolver configured (use WithExecutionResolver)")
	}

	out, err := r.api.ListExecutions(ctx, &awssfn.ListExecutionsInput{StateMachineArn: &ref})
	if err != nil {
		return resolog.Resolution{}, fmt.Errorf("list executions: %w", err)
	}

	execArn, ok := pickExecution(out.Executions)
	if !ok {
		return resolog.Resolution{}, fmt.Errorf("no executions found for state machine %q", ref)
	}

	return r.execution.Resolve(ctx, execArn)
}

// pickExecution chooses the newest RUNNING execution if any, else the newest
// execution overall. executions is assumed most-recent-first, as ListExecutions
// returns it.
func pickExecution(executions []types.ExecutionListItem) (string, bool) {
	if len(executions) == 0 {
		return "", false
	}
	for _, e := range executions {
		if e.Status == types.ExecutionStatusRunning {
			return deref(e.ExecutionArn), true
		}
	}
	return deref(executions[0].ExecutionArn), true
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// List implements resolog.Lister. filter is an optional state-machine name
// prefix (empty lists all). Resolve then takes one of the returned
// state-machine ARNs.
func (r *Resolver) List(ctx context.Context, filter string) ([]resolog.ResourceRef, error) {
	var refs []resolog.ResourceRef
	var token *string
	for {
		out, err := r.api.ListStateMachines(ctx, &awssfn.ListStateMachinesInput{NextToken: token})
		if err != nil {
			return nil, err
		}
		for _, sm := range out.StateMachines {
			name := deref(sm.Name)
			if filter != "" && !strings.HasPrefix(name, filter) {
				continue
			}
			ref := resolog.ResourceRef{
				Scheme: Scheme,
				Ref:    deref(sm.StateMachineArn),
				Label:  name,
			}
			if sm.CreationDate != nil {
				ref.StartedAt = *sm.CreationDate
			}
			refs = append(refs, ref)
		}
		if out.NextToken == nil {
			return refs, nil
		}
		token = out.NextToken
	}
}

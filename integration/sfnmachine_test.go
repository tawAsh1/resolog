//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"

	"github.com/tawAsh1/resolog"
	"github.com/tawAsh1/resolog/resolver/sfn"
	"github.com/tawAsh1/resolog/resolver/sfnmachine"
)

// TestSFNMachineResolverPicksNewestExecution creates a state machine and runs
// two Pass-only executions against it (the same fixture sfn_resolver_test.go
// uses, so no task-log discovery is involved), then resolves the machine
// through resolver/sfnmachine wired with the real resolver/sfn as its
// execution delegate — mirroring cmd/resolog/main.go's buildResolvers wiring.
// Asserts Resolve succeeds and the delegate's Resolution (Done closing on the
// newest execution reaching a terminal state) passes through unchanged. There
// is nothing else observable from here about *which* execution was picked
// (both are Pass-only, no Sources): pickExecution's logic is exercised more
// precisely against a fake in resolver/sfnmachine's own unit tests. What this
// integration test adds is that the real ListExecutions ordering and the real
// delegate wiring work end-to-end.
func TestSFNMachineResolverPicksNewestExecution(t *testing.T) {
	requireEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	cfg := loadConfig(t, ctx)
	api := newSFNClient(cfg)

	smName := uniqueName("resolog-integration-machine")
	smOut, err := api.CreateStateMachine(ctx, &awssfn.CreateStateMachineInput{
		Name:       aws.String(smName),
		Definition: aws.String(passOnlyDefinition),
		RoleArn:    aws.String(dummyRoleARN),
	})
	if err != nil {
		t.Fatalf("CreateStateMachine: %v", err)
	}
	t.Cleanup(func() {
		_, _ = api.DeleteStateMachine(context.Background(), &awssfn.DeleteStateMachineInput{
			StateMachineArn: smOut.StateMachineArn,
		})
	})

	// Run a first execution to completion, then start a second one. The
	// resolver should pick the second (newest) execution.
	firstExecOut := startAndAwaitExecution(t, ctx, api, smOut.StateMachineArn, uniqueName("exec-first"))
	secondExecOut := startAndAwaitExecution(t, ctx, api, smOut.StateMachineArn, uniqueName("exec-second"))

	execResolver := sfn.New(api)
	machineResolver := sfnmachine.New(api, sfnmachine.WithExecutionResolver(execResolver))

	res, err := machineResolver.Resolve(ctx, *smOut.StateMachineArn)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.Done == nil {
		t.Fatal("Resolution.Done is nil; sfnmachine should pass through the delegate's terminal signal")
	}

	var gotSources []string
	sourcesDone := make(chan struct{})
	go func() {
		defer close(sourcesDone)
		for s := range res.Sources {
			gotSources = append(gotSources, s.Key)
		}
	}()

	select {
	case <-res.Done:
		// expected: the picked execution reached a terminal state.
	case <-time.After(30 * time.Second):
		t.Fatal("Resolution.Done did not close within 30s")
	}
	select {
	case <-sourcesDone:
	case <-time.After(10 * time.Second):
		t.Fatal("Resolution.Sources did not close shortly after Done")
	}
	if len(gotSources) != 0 {
		t.Errorf("expected no Sources for Pass-only executions, got %v", gotSources)
	}

	// Sanity: both executions did in fact complete, and the second started
	// after the first — confirming the fixture actually exercises "newest".
	if !secondExecOut.StartDate.After(*firstExecOut.StartDate) {
		t.Fatalf("test fixture invariant broken: second execution (%v) did not start after first (%v)",
			secondExecOut.StartDate, firstExecOut.StartDate)
	}
}

// TestSFNMachineResolverList exercises the Lister side: List(ctx, "") must
// include a freshly created machine, and a non-matching prefix filter must
// exclude it.
func TestSFNMachineResolverList(t *testing.T) {
	requireEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cfg := loadConfig(t, ctx)
	api := newSFNClient(cfg)

	smName := uniqueName("resolog-integration-list-machine")
	smOut, err := api.CreateStateMachine(ctx, &awssfn.CreateStateMachineInput{
		Name:       aws.String(smName),
		Definition: aws.String(passOnlyDefinition),
		RoleArn:    aws.String(dummyRoleARN),
	})
	if err != nil {
		t.Fatalf("CreateStateMachine: %v", err)
	}
	t.Cleanup(func() {
		_, _ = api.DeleteStateMachine(context.Background(), &awssfn.DeleteStateMachineInput{
			StateMachineArn: smOut.StateMachineArn,
		})
	})

	machineResolver := sfnmachine.New(api, sfnmachine.WithExecutionResolver(sfn.New(api)))

	refs, err := machineResolver.List(ctx, "")
	if err != nil {
		t.Fatalf("List(\"\"): %v", err)
	}
	if !containsRef(refs, *smOut.StateMachineArn) {
		t.Errorf("List(\"\") did not include %s; got %+v", *smOut.StateMachineArn, refs)
	}

	filtered, err := machineResolver.List(ctx, uniqueName("no-such-prefix"))
	if err != nil {
		t.Fatalf("List(non-matching prefix): %v", err)
	}
	if containsRef(filtered, *smOut.StateMachineArn) {
		t.Errorf("List with a non-matching prefix should filter out %s; got %+v", *smOut.StateMachineArn, filtered)
	}
}

// startAndAwaitExecution starts an execution and waits for it to leave
// RUNNING, returning the StartExecution output plus its StartDate (fetched via
// DescribeExecution, since StartExecutionOutput doesn't carry it) for
// before/after comparisons.
func startAndAwaitExecution(t *testing.T, ctx context.Context, api *awssfn.Client, smArn *string, execName string) *awssfn.DescribeExecutionOutput {
	t.Helper()
	execOut, err := api.StartExecution(ctx, &awssfn.StartExecutionInput{
		StateMachineArn: smArn,
		Name:            aws.String(execName),
	})
	if err != nil {
		t.Fatalf("StartExecution: %v", err)
	}

	var desc *awssfn.DescribeExecutionOutput
	waitFor(t, 30*time.Second, 500*time.Millisecond, func() bool {
		d, err := api.DescribeExecution(ctx, &awssfn.DescribeExecutionInput{ExecutionArn: execOut.ExecutionArn})
		if err != nil || d.Status == "RUNNING" {
			return false
		}
		desc = d
		return true
	})
	return desc
}

// containsRef reports whether refs contains an entry whose Ref equals want.
func containsRef(refs []resolog.ResourceRef, want string) bool {
	for _, r := range refs {
		if r.Ref == want {
			return true
		}
	}
	return false
}

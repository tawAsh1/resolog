//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"

	"github.com/tawAsh1/resolog/resolver/sfn"
)

// dummyRoleARN is a syntactically valid IAM role ARN. LocalStack's Step
// Functions implementation does not validate that the role actually exists
// (there is no real IAM behind it in this test), so a fixed placeholder works
// for CreateStateMachine.
const dummyRoleARN = "arn:aws:iam::000000000000:role/resolog-integration-sfn"

// passOnlyDefinition is a state machine with a single Pass state. It produces
// no Lambda/Batch/ECS task history events, so the sfn resolver should surface
// zero Sources — but its execution still reaches a terminal status, which is
// what drives Resolution.Done. This validates the status-driven Done signal
// independent of task discovery, which needs Lambda/Batch/ECS support this
// resolver deliberately doesn't require of LocalStack.
const passOnlyDefinition = `{
	"Comment": "resolog integration test: no task logs, just a terminal status",
	"StartAt": "OK",
	"States": {
		"OK": { "Type": "Pass", "End": true }
	}
}`

// TestSFNResolverDoneOnSuccess creates a Pass-only state machine and
// execution against LocalStack, resolves it through resolver/sfn, and asserts
// Resolve returns no error and that Resolution.Done closes once the execution
// reaches SUCCEEDED — i.e. Done is driven by execution status, not by log
// activity (a Pass state emits none). Sources may legitimately be empty.
func TestSFNResolverDoneOnSuccess(t *testing.T) {
	requireEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cfg := loadConfig(t, ctx)
	api := newSFNClient(cfg)

	smName := uniqueName("resolog-integration-sm")
	execName := uniqueName("resolog-integration-exec")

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

	execOut, err := api.StartExecution(ctx, &awssfn.StartExecutionInput{
		StateMachineArn: smOut.StateMachineArn,
		Name:            aws.String(execName),
	})
	if err != nil {
		t.Fatalf("StartExecution: %v", err)
	}

	// Sanity-check the fixture assumption before exercising the resolver:
	// confirm LocalStack really did run the execution to completion and that
	// its history is exactly the shape lambdaFromEvent/batchJobID/ecsTaskARNs
	// in resolver/sfn expect to find nothing in (no task-scheduled events).
	waitFor(t, 30*time.Second, 500*time.Millisecond, func() bool {
		d, err := api.DescribeExecution(ctx, &awssfn.DescribeExecutionInput{ExecutionArn: execOut.ExecutionArn})
		return err == nil && d.Status != "RUNNING"
	})
	hist, err := api.GetExecutionHistory(ctx, &awssfn.GetExecutionHistoryInput{ExecutionArn: execOut.ExecutionArn})
	if err != nil {
		t.Fatalf("GetExecutionHistory: %v", err)
	}
	histJSON, _ := json.Marshal(hist.Events)
	t.Logf("execution history (%d events): %s", len(hist.Events), histJSON)

	resolver := sfn.New(api)
	res, err := resolver.Resolve(ctx, *execOut.ExecutionArn)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.Done == nil {
		t.Fatal("Resolution.Done is nil; sfn resolver should always report a terminal signal")
	}

	// Drain Sources concurrently with waiting for Done: discover() only closes
	// Sources after Done fires (it calls subwg.Wait() then close(sources)
	// inside the same goroutine that closes done), so blocking on Done first
	// without draining Sources could deadlock discover() on a full send.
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
		// expected: execution reached a terminal state (SUCCEEDED).
	case <-time.After(30 * time.Second):
		t.Fatal("Resolution.Done did not close within 30s of a successful execution")
	}

	select {
	case <-sourcesDone:
	case <-time.After(10 * time.Second):
		t.Fatal("Resolution.Sources did not close shortly after Done")
	}

	if len(gotSources) != 0 {
		t.Errorf("expected no Sources for a Pass-only execution, got %v", gotSources)
	}

	final, err := api.DescribeExecution(ctx, &awssfn.DescribeExecutionInput{ExecutionArn: execOut.ExecutionArn})
	if err != nil {
		t.Fatalf("DescribeExecution (final): %v", err)
	}
	if final.Status != "SUCCEEDED" {
		t.Errorf("execution status = %s, want SUCCEEDED", final.Status)
	}
}

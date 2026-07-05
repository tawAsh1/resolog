//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfn "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	cfntypes "github.com/aws/aws-sdk-go-v2/service/cloudformation/types"

	"github.com/tawAsh1/resolog"
	"github.com/tawAsh1/resolog/backend/poll"
	"github.com/tawAsh1/resolog/resolver/cfnstack"
)

// newCFNClient builds a CloudFormation client against the LocalStack endpoint.
func newCFNClient(cfg aws.Config) *awscfn.Client {
	return awscfn.NewFromConfig(cfg)
}

// logGroupStackTemplate is a minimal CloudFormation template with a single
// AWS::Logs::LogGroup, with an explicit LogGroupName so the test can
// PutLogEvents into it by name after the stack settles.
func logGroupStackTemplate(groupName string) string {
	tmpl := map[string]any{
		"Resources": map[string]any{
			"LogGroup": map[string]any{
				"Type": "AWS::Logs::LogGroup",
				"Properties": map[string]any{
					"LogGroupName": groupName,
				},
			},
		},
	}
	b, err := json.Marshal(tmpl)
	if err != nil {
		panic(err) // static input; a marshal failure would be a programming error
	}
	return string(b)
}

// createStackAndAwaitComplete creates a stack from body and polls
// DescribeStacks until it leaves CREATE_IN_PROGRESS, failing the test if it
// doesn't reach CREATE_COMPLETE. LocalStack's CloudFormation engine can take
// tens of seconds, hence the generous deadline. Registers cleanup to delete
// the stack.
func createStackAndAwaitComplete(t *testing.T, ctx context.Context, api *awscfn.Client, name, body string) {
	t.Helper()
	_, err := api.CreateStack(ctx, &awscfn.CreateStackInput{
		StackName:    aws.String(name),
		TemplateBody: aws.String(body),
	})
	if err != nil {
		t.Fatalf("CreateStack: %v", err)
	}
	t.Cleanup(func() {
		delCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = api.DeleteStack(delCtx, &awscfn.DeleteStackInput{StackName: aws.String(name)})
	})

	var lastStatus cfntypes.StackStatus
	waitFor(t, 90*time.Second, 2*time.Second, func() bool {
		out, err := api.DescribeStacks(ctx, &awscfn.DescribeStacksInput{StackName: aws.String(name)})
		if err != nil || len(out.Stacks) == 0 {
			return false
		}
		lastStatus = out.Stacks[0].StackStatus
		return lastStatus != cfntypes.StackStatusCreateInProgress
	})
	if lastStatus != cfntypes.StackStatusCreateComplete {
		t.Fatalf("stack %s ended in status %s, want CREATE_COMPLETE", name, lastStatus)
	}
}

// TestCFNStackResolverLogGroup creates a stack containing a single
// AWS::Logs::LogGroup, resolves "cfn-stack:<name>" via resolver/cfnstack (no
// delegates needed for a plain log group), and asserts the group's Source is
// discovered. It then writes a log line into that group and tails it with the
// poll backend, asserting the message arrives — an end-to-end exercise of
// cfnstack's ListStackResources walk feeding directly into a real backend.
func TestCFNStackResolverLogGroup(t *testing.T) {
	requireEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	cfg := loadConfig(t, ctx)
	cfnAPI := newCFNClient(cfg)
	logsAPI := newLogsClient(cfg)

	stackName := uniqueName("resolog-integration-stack")
	groupName := uniqueName("/resolog-integration/cfn-stack-log-group")
	createStackAndAwaitComplete(t, ctx, cfnAPI, stackName, logGroupStackTemplate(groupName))
	// The log group itself is stack-owned; deleting the stack (registered
	// above) removes it. No separate cleanup needed.

	resolver := cfnstack.New(cfnAPI)
	res, err := resolver.Resolve(ctx, stackName)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.Done != nil {
		t.Error("cfnstack Resolution.Done should always be nil (a stack is never terminal)")
	}

	var sources []resolog.Source
	deadline := time.After(30 * time.Second)
collectSources:
	for {
		select {
		case s, ok := <-res.Sources:
			if !ok {
				break collectSources
			}
			sources = append(sources, s)
		case <-deadline:
			t.Fatal("timed out waiting for Resolution.Sources to close")
		}
	}

	var found *resolog.Source
	for i := range sources {
		if sources[i].LogGroup == groupName {
			found = &sources[i]
		}
	}
	if found == nil {
		t.Fatalf("expected a Source for log group %q, got %+v", groupName, sources)
	}

	// Now exercise the actual tail path: write a line into the group and read
	// it back through the poll backend, using the resolved Source.
	stream := "resolog-integration-stream"
	createLogStream(t, ctx, logsAPI, groupName, stream)
	since := time.Now().Add(-time.Minute)
	msgs := []string{"hello from cfn-stack log group"}
	putEvents(t, ctx, logsAPI, groupName, stream, since.Add(time.Second), msgs)

	backend := poll.New(logsAPI, poll.Options{Since: since})
	sink := &collectSink{}
	tailCtx, tailCancel := context.WithTimeout(ctx, 30*time.Second)
	defer tailCancel()
	stream1, err := backend.Stream(tailCtx, *found)
	if err != nil {
		t.Fatalf("backend.Stream: %v", err)
	}
	if err := sink.Consume(tailCtx, stream1); err != nil && err != context.DeadlineExceeded {
		t.Fatalf("Consume: %v", err)
	}

	events := sink.snapshot()
	found2 := false
	for _, ev := range events {
		if ev.Message == msgs[0] {
			found2 = true
		}
	}
	if !found2 {
		t.Errorf("expected message %q among tailed events, got %+v", msgs[0], events)
	}
}

// TestCFNStackResolverStateMachineLoggingConfigUnsupported documents a
// LocalStack community-edition gap discovered by probing (not assumed from
// docs): CloudFormation happily creates an AWS::StepFunctions::StateMachine
// with a LoggingConfiguration block (CreateStack succeeds, GetTemplate shows
// the block verbatim), but LocalStack's CFN-to-StepFunctions resource handler
// does not propagate it — DescribeStateMachine on the resulting machine always
// reports Level: OFF and zero Destinations, regardless of what the template
// specified (verified both with a literal LogGroupArn and one built via
// Fn::GetAtt). That means resolver/cfnstack's
// AWS::StepFunctions::StateMachine -> logging-destination mapping (see
// stateMachineSource in resolver/cfnstack/cfnstack.go) has nothing to observe
// on LocalStack community: the resolver code path is correct, but this
// specific integration path cannot be exercised end-to-end here. Skipped
// rather than asserted, with the reproduction left in place so a future
// LocalStack upgrade can be tested by just removing the Skip.
func TestCFNStackResolverStateMachineLoggingConfigUnsupported(t *testing.T) {
	requireEndpoint(t)
	t.Skip("LocalStack community's CloudFormation does not propagate " +
		"AWS::StepFunctions::StateMachine's LoggingConfiguration to the created " +
		"machine (DescribeStateMachine always reports Level: OFF); see comment above")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	cfg := loadConfig(t, ctx)
	cfnAPI := newCFNClient(cfg)
	sfnAPI := newSFNClient(cfg)

	stackName := uniqueName("resolog-integration-sm-stack")
	groupName := uniqueName("/resolog-integration/cfn-stack-sm-logs")
	tmpl := map[string]any{
		"Resources": map[string]any{
			"LogGroup": map[string]any{
				"Type": "AWS::Logs::LogGroup",
				"Properties": map[string]any{
					"LogGroupName": groupName,
				},
			},
			"StateMachine": map[string]any{
				"Type": "AWS::StepFunctions::StateMachine",
				"Properties": map[string]any{
					"DefinitionString": passOnlyDefinition,
					"RoleArn":          dummyRoleARN,
					"LoggingConfiguration": map[string]any{
						"Level": "ALL",
						"Destinations": []map[string]any{
							{
								"CloudWatchLogsLogGroup": map[string]any{
									"LogGroupArn": map[string]any{"Fn::GetAtt": []string{"LogGroup", "Arn"}},
								},
							},
						},
					},
				},
			},
		},
	}
	body, err := json.Marshal(tmpl)
	if err != nil {
		t.Fatalf("marshal template: %v", err)
	}
	createStackAndAwaitComplete(t, ctx, cfnAPI, stackName, string(body))

	resolver := cfnstack.New(cfnAPI, cfnstack.WithSFNClient(sfnAPI))
	res, err := resolver.Resolve(ctx, stackName)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	var sources []resolog.Source
	for s := range res.Sources {
		sources = append(sources, s)
	}
	if len(sources) == 0 {
		t.Fatal("expected the state machine's logging destination to surface as a Source")
	}
}

// TestCFNStackResolverList exercises the Lister side: List(ctx, "") must
// include a freshly created stack, and a non-matching prefix filter must
// exclude it.
func TestCFNStackResolverList(t *testing.T) {
	requireEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	cfg := loadConfig(t, ctx)
	cfnAPI := newCFNClient(cfg)

	stackName := uniqueName("resolog-integration-list-stack")
	groupName := uniqueName("/resolog-integration/cfn-stack-list-log-group")
	createStackAndAwaitComplete(t, ctx, cfnAPI, stackName, logGroupStackTemplate(groupName))

	resolver := cfnstack.New(cfnAPI)

	refs, err := resolver.List(ctx, "")
	if err != nil {
		t.Fatalf("List(\"\"): %v", err)
	}
	if !containsRef(refs, stackName) {
		t.Errorf("List(\"\") did not include %s; got %+v", stackName, refs)
	}

	filtered, err := resolver.List(ctx, uniqueName("no-such-prefix"))
	if err != nil {
		t.Fatalf("List(non-matching prefix): %v", err)
	}
	if containsRef(filtered, stackName) {
		t.Errorf("List with a non-matching prefix should filter out %s; got %+v", stackName, filtered)
	}
}

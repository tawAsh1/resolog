package cfnstack

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfn "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	cfntypes "github.com/aws/aws-sdk-go-v2/service/cloudformation/types"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/tawAsh1/resolog"
)

// fakeAPI answers ListStackResources from a map of stack name/id -> pages of
// resource summaries, and ListStacks from a fixed slice.
type fakeAPI struct {
	resources map[string][][]cfntypes.StackResourceSummary
	stacks    []cfntypes.StackSummary
}

func (f fakeAPI) ListStackResources(ctx context.Context, in *awscfn.ListStackResourcesInput, _ ...func(*awscfn.Options)) (*awscfn.ListStackResourcesOutput, error) {
	pages, ok := f.resources[aws.ToString(in.StackName)]
	if !ok {
		return nil, fmt.Errorf("stack %q does not exist", aws.ToString(in.StackName))
	}
	page := 0
	if in.NextToken != nil {
		fmt.Sscanf(*in.NextToken, "%d", &page)
	}
	out := &awscfn.ListStackResourcesOutput{StackResourceSummaries: pages[page]}
	if page+1 < len(pages) {
		out.NextToken = aws.String(fmt.Sprintf("%d", page+1))
	}
	return out, nil
}

func (f fakeAPI) ListStacks(ctx context.Context, in *awscfn.ListStacksInput, _ ...func(*awscfn.Options)) (*awscfn.ListStacksOutput, error) {
	return &awscfn.ListStacksOutput{StackSummaries: f.stacks}, nil
}

// fakeSFN answers DescribeStateMachine from a map of arn -> logging config
// (nil value = no logging configured).
type fakeSFN struct {
	logging map[string]*sfntypes.LoggingConfiguration
}

func (f fakeSFN) DescribeStateMachine(ctx context.Context, in *awssfn.DescribeStateMachineInput, _ ...func(*awssfn.Options)) (*awssfn.DescribeStateMachineOutput, error) {
	cfg, ok := f.logging[aws.ToString(in.StateMachineArn)]
	if !ok {
		return nil, fmt.Errorf("state machine not found")
	}
	return &awssfn.DescribeStateMachineOutput{LoggingConfiguration: cfg}, nil
}

// fakeECSService is a stand-in delegate Resolver: it records the service ARN
// it was asked to resolve and returns one source for it.
type fakeECSService struct{ resolved chan string }

func (f *fakeECSService) Scheme() string { return "ecs-service" }
func (f *fakeECSService) Resolve(ctx context.Context, ref string) (resolog.Resolution, error) {
	f.resolved <- ref
	src := make(chan resolog.Source, 1)
	src <- resolog.Source{Key: "ecs:" + ref, Label: "ecs/app", LogGroup: "/ecs/g", LogStream: ref}
	close(src)
	return resolog.Resolution{Sources: src}, nil
}

func resource(typ, physicalID string) cfntypes.StackResourceSummary {
	return cfntypes.StackResourceSummary{
		ResourceType:       aws.String(typ),
		PhysicalResourceId: aws.String(physicalID),
	}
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

func byKey(srcs []resolog.Source) map[string]resolog.Source {
	m := map[string]resolog.Source{}
	for _, s := range srcs {
		m[s.Key] = s
	}
	return m
}

func TestResolveMapsResourceTypes(t *testing.T) {
	api := fakeAPI{resources: map[string][][]cfntypes.StackResourceSummary{
		"my-stack": {{
			resource("AWS::Logs::LogGroup", "/my/group"),
			resource("AWS::Lambda::Function", "ingest"),
			resource("AWS::StepFunctions::StateMachine", "arn:sm:with-logs"),
			resource("AWS::StepFunctions::StateMachine", "arn:sm:without-logs"),
			resource("AWS::DynamoDB::Table", "ignored"), // no logs, skipped
		}},
	}}
	sfnAPI := fakeSFN{logging: map[string]*sfntypes.LoggingConfiguration{
		"arn:sm:with-logs": {Destinations: []sfntypes.LogDestination{{
			CloudWatchLogsLogGroup: &sfntypes.CloudWatchLogsLogGroup{
				LogGroupArn: aws.String("arn:aws:logs:us-east-1:111:log-group:/sfn/my-machine:*"),
			},
		}}},
		"arn:sm:without-logs": nil,
	}}

	res, err := New(api, WithSFNClient(sfnAPI)).Resolve(context.Background(), "my-stack")
	if err != nil {
		t.Fatal(err)
	}
	got := byKey(drain(t, res))

	if len(got) != 3 {
		t.Fatalf("got %d sources, want 3: %+v", len(got), got)
	}
	if s := got["/my/group"]; s.LogGroup != "/my/group" || s.Label != "/my/group" {
		t.Errorf("log-group source = %+v", s)
	}
	if s := got["lambda:ingest"]; s.LogGroup != "/aws/lambda/ingest" || s.Label != "λ ingest" {
		t.Errorf("lambda source = %+v", s)
	}
	if s := got["/sfn/my-machine"]; s.LogGroup != "/sfn/my-machine" {
		t.Errorf("state-machine source = %+v", s)
	}
	if res.Done != nil {
		t.Error("Done must be nil: a stack is never terminal")
	}
}

func TestResolveNotFound(t *testing.T) {
	api := fakeAPI{resources: map[string][][]cfntypes.StackResourceSummary{}}
	if _, err := New(api).Resolve(context.Background(), "missing"); err == nil {
		t.Fatal("expected error for a missing stack")
	}
}

func TestResolveSkipsStateMachinesWithoutSFNClient(t *testing.T) {
	api := fakeAPI{resources: map[string][][]cfntypes.StackResourceSummary{
		"my-stack": {{resource("AWS::StepFunctions::StateMachine", "arn:sm:x")}},
	}}
	res, err := New(api).Resolve(context.Background(), "my-stack")
	if err != nil {
		t.Fatal(err)
	}
	if got := drain(t, res); len(got) != 0 {
		t.Fatalf("got %+v, want no sources without an sfn client", got)
	}
}

func TestResolveDelegatesECSService(t *testing.T) {
	const svcArn = "arn:aws:ecs:us-east-1:111:service/prod/web"
	api := fakeAPI{resources: map[string][][]cfntypes.StackResourceSummary{
		"my-stack": {{
			resource("AWS::ECS::Service", svcArn),
			// The same service twice must be delegated only once.
			resource("AWS::ECS::Service", svcArn),
		}},
	}}
	fe := &fakeECSService{resolved: make(chan string, 2)}

	res, err := New(api, WithECSServiceResolver(fe)).Resolve(context.Background(), "my-stack")
	if err != nil {
		t.Fatal(err)
	}
	got := drain(t, res)
	if len(got) != 1 || got[0].Key != "ecs:"+svcArn {
		t.Fatalf("got %+v, want one delegated ecs-service source", got)
	}
	select {
	case arn := <-fe.resolved:
		if arn != svcArn {
			t.Errorf("delegate resolved %q, want %q", arn, svcArn)
		}
	default:
		t.Error("delegate was not invoked")
	}
	select {
	case arn := <-fe.resolved:
		t.Errorf("delegate invoked twice (second ref %q), want once", arn)
	default:
	}
}

func TestResolveSkipsECSServiceWithoutDelegate(t *testing.T) {
	api := fakeAPI{resources: map[string][][]cfntypes.StackResourceSummary{
		"my-stack": {{resource("AWS::ECS::Service", "arn:aws:ecs:us-east-1:111:service/prod/web")}},
	}}
	res, err := New(api).Resolve(context.Background(), "my-stack")
	if err != nil {
		t.Fatal(err)
	}
	if got := drain(t, res); len(got) != 0 {
		t.Fatalf("got %+v, want no sources without an ecs-service delegate", got)
	}
}

func TestResolveRecursesNestedStacksAndGuardsCycles(t *testing.T) {
	// parent -> nested (a lambda) -> parent again (cycle, must terminate).
	api := fakeAPI{resources: map[string][][]cfntypes.StackResourceSummary{
		"parent": {{
			resource("AWS::Lambda::Function", "top"),
			resource("AWS::CloudFormation::Stack", "nested"),
		}},
		"nested": {{
			resource("AWS::Lambda::Function", "inner"),
			resource("AWS::CloudFormation::Stack", "parent"), // cycle
		}},
	}}
	res, err := New(api).Resolve(context.Background(), "parent")
	if err != nil {
		t.Fatal(err)
	}
	got := byKey(drain(t, res))
	if len(got) != 2 {
		t.Fatalf("got %d sources, want 2 (cycle must not duplicate or hang): %+v", len(got), got)
	}
	if _, ok := got["lambda:inner"]; !ok {
		t.Errorf("nested stack's lambda not discovered: %+v", got)
	}
}

func TestResolveCapsNestingDepth(t *testing.T) {
	// A chain deeper than maxNestingDepth: the lambda at the bottom must not
	// be reached.
	resources := map[string][][]cfntypes.StackResourceSummary{}
	for i := 0; i <= maxNestingDepth+1; i++ {
		child := fmt.Sprintf("stack-%d", i+1)
		resources[fmt.Sprintf("stack-%d", i)] = [][]cfntypes.StackResourceSummary{
			{resource("AWS::CloudFormation::Stack", child)},
		}
	}
	resources[fmt.Sprintf("stack-%d", maxNestingDepth+2)] = [][]cfntypes.StackResourceSummary{
		{resource("AWS::Lambda::Function", "too-deep")},
	}
	api := fakeAPI{resources: resources}
	res, err := New(api).Resolve(context.Background(), "stack-0")
	if err != nil {
		t.Fatal(err)
	}
	if got := drain(t, res); len(got) != 0 {
		t.Fatalf("got %+v, want nothing past the depth cap", got)
	}
}

func TestResolveDedupsAcrossPagesAndStacks(t *testing.T) {
	// The same lambda appears on two pages of the same stack: one source.
	api := fakeAPI{resources: map[string][][]cfntypes.StackResourceSummary{
		"my-stack": {
			{resource("AWS::Lambda::Function", "dup")},
			{resource("AWS::Lambda::Function", "dup"), resource("AWS::Lambda::Function", "other")},
		},
	}}
	res, err := New(api).Resolve(context.Background(), "my-stack")
	if err != nil {
		t.Fatal(err)
	}
	got := drain(t, res)
	if len(got) != 2 {
		t.Fatalf("got %d sources, want 2 (paginated + de-duplicated): %+v", len(got), got)
	}
}

func TestGroupFromARN(t *testing.T) {
	cases := map[string]string{
		"arn:aws:logs:us-east-1:111:log-group:/sfn/machine:*": "/sfn/machine",
		"arn:aws:logs:us-east-1:111:log-group:/sfn/machine":   "/sfn/machine",
		"arn:aws:s3:::bucket":                                 "",
		"not-an-arn":                                          "",
	}
	for in, want := range cases {
		if got := groupFromARN(in); got != want {
			t.Errorf("groupFromARN(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestList(t *testing.T) {
	now := time.Now()
	api := fakeAPI{stacks: []cfntypes.StackSummary{
		{StackName: aws.String("prod-api"), StackStatus: cfntypes.StackStatusCreateComplete, CreationTime: &now},
		{StackName: aws.String("prod-web"), StackStatus: cfntypes.StackStatusUpdateComplete, CreationTime: &now},
		{StackName: aws.String("prod-old"), StackStatus: cfntypes.StackStatusDeleteComplete, CreationTime: &now},
		{StackName: aws.String("staging-api"), StackStatus: cfntypes.StackStatusCreateComplete, CreationTime: &now},
	}}
	refs, err := New(api).List(context.Background(), "prod")
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 2 {
		t.Fatalf("got %d refs, want 2 (deleted excluded, prefix filtered): %+v", len(refs), refs)
	}
	if refs[0].Ref != "prod-api" || refs[0].Status != string(cfntypes.StackStatusCreateComplete) {
		t.Errorf("refs[0] = %+v", refs[0])
	}

	all, err := New(api).List(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 {
		t.Fatalf("got %d refs, want 3 (empty filter lists all but deleted)", len(all))
	}
}

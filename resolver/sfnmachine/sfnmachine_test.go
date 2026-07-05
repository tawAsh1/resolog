package sfnmachine

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssfn "github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/tawAsh1/resolog"
)

// fakeAPI answers ListExecutions and ListStateMachines from fixed slices.
type fakeAPI struct {
	executions    []types.ExecutionListItem
	stateMachines []types.StateMachineListItem
}

func (f fakeAPI) ListExecutions(ctx context.Context, in *awssfn.ListExecutionsInput, _ ...func(*awssfn.Options)) (*awssfn.ListExecutionsOutput, error) {
	return &awssfn.ListExecutionsOutput{Executions: f.executions}, nil
}

func (f fakeAPI) ListStateMachines(ctx context.Context, in *awssfn.ListStateMachinesInput, _ ...func(*awssfn.Options)) (*awssfn.ListStateMachinesOutput, error) {
	return &awssfn.ListStateMachinesOutput{StateMachines: f.stateMachines}, nil
}

// fakeExecutionResolver is a stand-in delegate: it records the execution ARN it
// was asked to resolve and returns a fixed Resolution for it.
type fakeExecutionResolver struct {
	resolved chan string
	res      resolog.Resolution
	err      error
}

func (f *fakeExecutionResolver) Scheme() string { return "sfn-execution" }
func (f *fakeExecutionResolver) Resolve(ctx context.Context, ref string) (resolog.Resolution, error) {
	f.resolved <- ref
	return f.res, f.err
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

func TestResolveNoExecutionResolverErrors(t *testing.T) {
	api := fakeAPI{}
	_, err := New(api).Resolve(context.Background(), "arn:aws:states:us-east-1:111:stateMachine:sm")
	if err == nil {
		t.Fatal("expected error without an execution resolver configured")
	}
}

func TestResolveNoExecutionsErrors(t *testing.T) {
	api := fakeAPI{}
	fe := &fakeExecutionResolver{resolved: make(chan string, 1)}
	_, err := New(api, WithExecutionResolver(fe)).Resolve(context.Background(), "arn:aws:states:us-east-1:111:stateMachine:sm")
	if err == nil {
		t.Fatal("expected 'no executions found' error")
	}
}

func TestResolvePicksNewestRunning(t *testing.T) {
	// ListExecutions returns most-recent-first; a RUNNING execution further
	// back in the list must still win over a newer SUCCEEDED one.
	executions := []types.ExecutionListItem{
		{ExecutionArn: aws.String("exec:newest-succeeded"), Status: types.ExecutionStatusSucceeded},
		{ExecutionArn: aws.String("exec:older-running"), Status: types.ExecutionStatusRunning},
		{ExecutionArn: aws.String("exec:oldest-succeeded"), Status: types.ExecutionStatusSucceeded},
	}
	api := fakeAPI{executions: executions}

	src := make(chan resolog.Source, 1)
	src <- resolog.Source{Key: "lambda:x", Label: "λ x", LogGroup: "/aws/lambda/x"}
	close(src)
	done := make(chan struct{})
	close(done)
	fe := &fakeExecutionResolver{resolved: make(chan string, 1), res: resolog.Resolution{Sources: src, Done: done}}

	res, err := New(api, WithExecutionResolver(fe)).Resolve(context.Background(), "arn:aws:states:us-east-1:111:stateMachine:sm")
	if err != nil {
		t.Fatal(err)
	}

	select {
	case picked := <-fe.resolved:
		if picked != "exec:older-running" {
			t.Errorf("delegate resolved %q, want exec:older-running", picked)
		}
	default:
		t.Fatal("delegate was not invoked")
	}

	got := drain(t, res)
	if len(got) != 1 || got[0].Key != "lambda:x" {
		t.Fatalf("got %+v, want the delegate's one source passed through", got)
	}
	select {
	case <-res.Done:
	case <-time.After(time.Second):
		t.Fatal("Done not passed through from delegate")
	}
}

func TestResolvePicksNewestWhenNoneRunning(t *testing.T) {
	executions := []types.ExecutionListItem{
		{ExecutionArn: aws.String("exec:newest"), Status: types.ExecutionStatusSucceeded},
		{ExecutionArn: aws.String("exec:oldest"), Status: types.ExecutionStatusFailed},
	}
	api := fakeAPI{executions: executions}
	fe := &fakeExecutionResolver{resolved: make(chan string, 1), res: resolog.Resolution{}}

	if _, err := New(api, WithExecutionResolver(fe)).Resolve(context.Background(), "sm-arn"); err != nil {
		t.Fatal(err)
	}
	select {
	case picked := <-fe.resolved:
		if picked != "exec:newest" {
			t.Errorf("delegate resolved %q, want exec:newest", picked)
		}
	default:
		t.Fatal("delegate was not invoked")
	}
}

func TestList(t *testing.T) {
	api := fakeAPI{stateMachines: []types.StateMachineListItem{
		{Name: aws.String("ingest-flow"), StateMachineArn: aws.String("arn:sm:ingest-flow")},
		{Name: aws.String("other-flow"), StateMachineArn: aws.String("arn:sm:other-flow")},
	}}
	refs, err := New(api).List(context.Background(), "ingest")
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0].Ref != "arn:sm:ingest-flow" {
		t.Fatalf("refs = %+v", refs)
	}

	// Empty filter lists all.
	all, err := New(api).List(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 {
		t.Fatalf("got %d refs, want 2", len(all))
	}
}

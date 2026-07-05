//go:build integration

package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cwl "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	cwltypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"

	"github.com/tawAsh1/resolog"
	"github.com/tawAsh1/resolog/backend/poll"
	"github.com/tawAsh1/resolog/resolver/loggroup"
)

// createLogGroup creates a log group, registering cleanup. Uses the
// CloudWatch Logs API directly (the same surface the poll backend and
// loggroup resolver use) so this is a fair end-to-end exercise, not a
// shortcut around it.
func createLogGroup(t *testing.T, ctx context.Context, api *cwl.Client, group string) {
	t.Helper()
	_, err := api.CreateLogGroup(ctx, &cwl.CreateLogGroupInput{LogGroupName: aws.String(group)})
	if err != nil {
		t.Fatalf("create log group %q: %v", group, err)
	}
	t.Cleanup(func() {
		_, _ = api.DeleteLogGroup(context.Background(), &cwl.DeleteLogGroupInput{LogGroupName: aws.String(group)})
	})
}

// createLogStream creates a stream inside an already-created group.
func createLogStream(t *testing.T, ctx context.Context, api *cwl.Client, group, stream string) {
	t.Helper()
	_, err := api.CreateLogStream(ctx, &cwl.CreateLogStreamInput{
		LogGroupName:  aws.String(group),
		LogStreamName: aws.String(stream),
	})
	if err != nil {
		t.Fatalf("create log stream %q: %v", stream, err)
	}
}

// createLogGroupAndStream creates a log group and a single stream inside it.
func createLogGroupAndStream(t *testing.T, ctx context.Context, api *cwl.Client, group, stream string) {
	t.Helper()
	createLogGroup(t, ctx, api, group)
	createLogStream(t, ctx, api, group, stream)
}

// putEvents writes msgs to group/stream, each timestamped ts (in order, one
// millisecond apart to keep CloudWatch's "events must be roughly ordered"
// validation happy), and returns the timestamps used.
func putEvents(t *testing.T, ctx context.Context, api *cwl.Client, group, stream string, start time.Time, msgs []string) []time.Time {
	t.Helper()
	events := make([]cwltypes.InputLogEvent, len(msgs))
	timestamps := make([]time.Time, len(msgs))
	for i, m := range msgs {
		// Round-trip through UnixMilli so the returned timestamps match the
		// millisecond precision resolog.Event carries (poll.go's toEvent builds
		// Timestamp via time.UnixMilli), letting callers compare with Equal.
		ts := time.UnixMilli(start.Add(time.Duration(i) * time.Millisecond).UnixMilli())
		timestamps[i] = ts
		events[i] = cwltypes.InputLogEvent{
			Message:   aws.String(m),
			Timestamp: aws.Int64(ts.UnixMilli()),
		}
	}
	_, err := api.PutLogEvents(ctx, &cwl.PutLogEventsInput{
		LogGroupName:  aws.String(group),
		LogStreamName: aws.String(stream),
		LogEvents:     events,
	})
	if err != nil {
		t.Fatalf("put log events: %v", err)
	}
	return timestamps
}

// TestLogGroupPollHistorical exercises the simplest full path: create a log
// group + stream, write known messages via PutLogEvents, resolve
// "log-group:<name>" through resolver/loggroup, and Tail it with the poll
// backend (Since covering the write window) into a collecting sink. Asserts
// every message arrives with the right timestamp and Source.LogGroup.
func TestLogGroupPollHistorical(t *testing.T) {
	endpoint := requireEndpoint(t)
	t.Logf("using LocalStack at %s", endpoint)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cfg := loadConfig(t, ctx)
	logsAPI := newLogsClient(cfg)

	group := uniqueName("/resolog-integration/historical")
	stream := "stream-a"
	createLogGroupAndStream(t, ctx, logsAPI, group, stream)

	since := time.Now().Add(-time.Minute)
	msgs := []string{"hello world", "second line", "third line with data"}
	timestamps := putEvents(t, ctx, logsAPI, group, stream, since.Add(time.Second), msgs)

	res, err := loggroup.New().Resolve(ctx, group+":"+stream)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}

	backend := poll.New(logsAPI, poll.Options{Since: since})
	sink := &collectSink{}
	if err := resolog.Tail(ctx, res, backend, sink); err != nil {
		t.Fatalf("Tail: %v", err)
	}

	events := sink.snapshot()
	if len(events) != len(msgs) {
		t.Fatalf("got %d events, want %d: %+v", len(events), len(msgs), events)
	}
	for i, ev := range events {
		if ev.Message != msgs[i] {
			t.Errorf("event %d message = %q, want %q", i, ev.Message, msgs[i])
		}
		if ev.Source.LogGroup != group {
			t.Errorf("event %d Source.LogGroup = %q, want %q", i, ev.Source.LogGroup, group)
		}
		wantTS := timestamps[i]
		if !ev.Timestamp.Equal(wantTS) {
			t.Errorf("event %d Timestamp = %v, want %v", i, ev.Timestamp, wantTS)
		}
	}
}

// TestLogGroupPollFollow starts Tail with poll.Options{Follow: true} against a
// group-wide source before any events exist, then writes new lines and asserts
// they arrive within a deadline. Cancelling ctx must make Tail return promptly
// (clean shutdown, no goroutine leak observable from here).
func TestLogGroupPollFollow(t *testing.T) {
	requireEndpoint(t)
	ctx, cancelRoot := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancelRoot()

	cfg := loadConfig(t, ctx)
	logsAPI := newLogsClient(cfg)

	group := uniqueName("/resolog-integration/follow")
	stream := "stream-a"
	createLogGroupAndStream(t, ctx, logsAPI, group, stream)

	res, err := loggroup.New().Resolve(ctx, group) // group-wide source
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}

	backend := poll.New(logsAPI, poll.Options{Follow: true, Interval: time.Second})
	sink := &collectSink{}

	tailCtx, cancelTail := context.WithCancel(ctx)
	tailDone := make(chan error, 1)
	go func() { tailDone <- resolog.Tail(tailCtx, res, backend, sink) }()

	// Give the poll loop a moment to start, then write new lines.
	time.Sleep(2 * time.Second)
	putEvents(t, ctx, logsAPI, group, stream, time.Now(), []string{"follow-1", "follow-2"})

	waitFor(t, 30*time.Second, 500*time.Millisecond, func() bool {
		return sink.len() >= 2
	})

	events := sink.snapshot()
	seen := map[string]bool{}
	for _, ev := range events {
		seen[ev.Message] = true
		if ev.Source.LogGroup != group {
			t.Errorf("event Source.LogGroup = %q, want %q", ev.Source.LogGroup, group)
		}
	}
	for _, want := range []string{"follow-1", "follow-2"} {
		if !seen[want] {
			t.Errorf("missing expected message %q in %v", want, events)
		}
	}

	// Cancel and require Tail to return promptly: clean shutdown.
	cancelTail()
	select {
	case err := <-tailDone:
		if err != nil && err != context.Canceled {
			t.Errorf("Tail returned unexpected error after cancel: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Tail did not return within 10s of context cancellation")
	}
}

// TestLogGroupPollMultiStream puts events into two separate streams within one
// log group and resolves the group as a whole (no LogStream narrowing), so the
// poll backend's per-event stream folding kicks in. Per poll.go's toEvent, a
// group-wide source gets its Label and Key rewritten per underlying CloudWatch
// stream ("group-label stream-name" / "group\x00stream-name"), which is what
// lets the renderer's gutter distinguish streams that share one Source. This
// asserts on that actual behavior rather than assuming a different shape.
func TestLogGroupPollMultiStream(t *testing.T) {
	endpoint := requireEndpoint(t)
	t.Logf("using LocalStack at %s", endpoint)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cfg := loadConfig(t, ctx)
	logsAPI := newLogsClient(cfg)

	group := uniqueName("/resolog-integration/multistream")
	streamA, streamB := "stream-a", "stream-b"
	createLogGroup(t, ctx, logsAPI, group)
	createLogStream(t, ctx, logsAPI, group, streamA)
	createLogStream(t, ctx, logsAPI, group, streamB)

	since := time.Now().Add(-time.Minute)
	base := since.Add(time.Second)
	putEvents(t, ctx, logsAPI, group, streamA, base, []string{"a-1", "a-2"})
	putEvents(t, ctx, logsAPI, group, streamB, base, []string{"b-1", "b-2"})

	// Resolve the bare group: no ":stream" suffix, so LogStream is empty and
	// FilterLogEvents scans every stream in the group.
	res, err := loggroup.New().Resolve(ctx, group)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}

	backend := poll.New(logsAPI, poll.Options{Since: since})
	sink := &collectSink{}
	if err := resolog.Tail(ctx, res, backend, sink); err != nil {
		t.Fatalf("Tail: %v", err)
	}

	events := sink.snapshot()
	if len(events) != 4 {
		t.Fatalf("got %d events, want 4: %+v", len(events), events)
	}

	byMessage := map[string]resolog.Event{}
	for _, ev := range events {
		byMessage[ev.Message] = ev
		if ev.Source.LogGroup != group {
			t.Errorf("event %q Source.LogGroup = %q, want %q", ev.Message, ev.Source.LogGroup, group)
		}
	}
	for _, want := range []string{"a-1", "a-2", "b-1", "b-2"} {
		if _, ok := byMessage[want]; !ok {
			t.Errorf("missing message %q in %+v", want, events)
		}
	}

	// toEvent folds the per-event CloudWatch stream name into Label/Key for a
	// group-wide source: Label becomes "<group> <stream>" and Key becomes
	// "<group>\x00<stream>". Confirm the two streams are distinguished that way.
	wantKeyA := fmt.Sprintf("%s\x00%s", group, streamA)
	wantKeyB := fmt.Sprintf("%s\x00%s", group, streamB)
	if ev := byMessage["a-1"]; ev.Source.Key != wantKeyA {
		t.Errorf("a-1 Source.Key = %q, want %q", ev.Source.Key, wantKeyA)
	}
	if ev := byMessage["b-1"]; ev.Source.Key != wantKeyB {
		t.Errorf("b-1 Source.Key = %q, want %q", ev.Source.Key, wantKeyB)
	}
	if byMessage["a-1"].Source.Key == byMessage["b-1"].Source.Key {
		t.Error("expected distinct Source.Key per stream, got the same for both")
	}
	wantLabelA := group + " " + streamA
	if ev := byMessage["a-1"]; ev.Source.Label != wantLabelA {
		t.Errorf("a-1 Source.Label = %q, want %q", ev.Source.Label, wantLabelA)
	}
}

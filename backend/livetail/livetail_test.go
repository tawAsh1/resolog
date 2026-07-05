package livetail

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cwl "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	cwltypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"

	"github.com/tawAsh1/resolog"
)

// fakeAPI records every StartLiveTailInput and returns an error, so tests can
// inspect requests without a working event stream (the SDK's
// StartLiveTailOutput event stream isn't constructible outside the SDK; see
// the package doc comment). err overrides the default error when set. The
// mutex matters: the batcher opens sessions from a timer goroutine.
type fakeAPI struct {
	mu  sync.Mutex
	ins []*cwl.StartLiveTailInput
	err error
}

func (f *fakeAPI) StartLiveTail(_ context.Context, in *cwl.StartLiveTailInput, _ ...func(*cwl.Options)) (*cwl.StartLiveTailOutput, error) {
	f.mu.Lock()
	f.ins = append(f.ins, in)
	f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return nil, errors.New("fake: no live session")
}

func (f *fakeAPI) calls() []*cwl.StartLiveTailInput {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*cwl.StartLiveTailInput(nil), f.ins...)
}

func (f *fakeAPI) lastIn() *cwl.StartLiveTailInput {
	calls := f.calls()
	if len(calls) == 0 {
		return nil
	}
	return calls[len(calls)-1]
}

// newTestBackend builds a Backend with a coalescing window and a reopen
// backoff short enough for tests; New's defaults stay coalesceWindow and
// nextDelay (asserted separately).
func newTestBackend(api API, opts ...Option) *Backend {
	b := New(api, "us-east-1", "111", opts...)
	b.window = 5 * time.Millisecond
	b.reopenDelay = func(int) time.Duration { return time.Millisecond }
	return b
}

func TestNewDefaultsToCoalesceWindow(t *testing.T) {
	if got := New(&fakeAPI{}, "us-east-1", "111").window; got != coalesceWindow {
		t.Errorf("New window = %v, want %v", got, coalesceWindow)
	}
}

// WithFilterPattern should be passed through as LogEventFilterPattern.
func TestStreamSetsFilterPatternFromOption(t *testing.T) {
	api := &fakeAPI{}
	b := newTestBackend(api, WithFilterPattern("?ERROR ?WARN"))
	if _, err := b.Stream(context.Background(), resolog.Source{LogGroup: "g"}); err == nil {
		t.Fatal("expected the fake API's error to surface")
	}
	if api.lastIn() == nil || api.lastIn().LogEventFilterPattern == nil {
		t.Fatal("LogEventFilterPattern not set")
	}
	if got := *api.lastIn().LogEventFilterPattern; got != "?ERROR ?WARN" {
		t.Errorf("LogEventFilterPattern = %q, want %q", got, "?ERROR ?WARN")
	}
}

// Without WithFilterPattern, LogEventFilterPattern must stay nil (no filter),
// and New must remain usable with no options (backward compatibility).
func TestStreamLeavesFilterPatternUnsetByDefault(t *testing.T) {
	api := &fakeAPI{}
	b := newTestBackend(api)
	if _, err := b.Stream(context.Background(), resolog.Source{LogGroup: "g"}); err == nil {
		t.Fatal("expected the fake API's error to surface")
	}
	if api.lastIn() == nil {
		t.Fatal("no request recorded")
	}
	if api.lastIn().LogEventFilterPattern != nil {
		t.Errorf("LogEventFilterPattern = %q, want nil", *api.lastIn().LogEventFilterPattern)
	}
}

// streamConcurrently runs one Stream call per source on its own goroutine —
// the way Tail drives a Backend — and returns each call's error. Stream blocks
// until its batch's sessions open, so concurrent registration is the only way
// sources can share a window.
func streamConcurrently(b *Backend, srcs ...resolog.Source) []error {
	errs := make([]error, len(srcs))
	var wg sync.WaitGroup
	for i, src := range srcs {
		wg.Add(1)
		go func(i int, src resolog.Source) {
			defer wg.Done()
			_, errs[i] = b.Stream(context.Background(), src)
		}(i, src)
	}
	wg.Wait()
	return errs
}

// A burst of registrations inside one coalescing window must share sessions:
// two group-wide sources land in ONE StartLiveTail call carrying both ARNs.
func TestStreamCoalescesBurstIntoSharedSession(t *testing.T) {
	api := &fakeAPI{}
	b := newTestBackend(api)
	b.window = 100 * time.Millisecond // generous: both goroutines must land in it

	errs := streamConcurrently(b,
		resolog.Source{Key: "a", LogGroup: "group-a"},
		resolog.Source{Key: "b", LogGroup: "group-b"},
	)
	for i, err := range errs {
		if err == nil {
			t.Fatalf("source %d: expected the fake API's error to surface", i)
		}
	}

	calls := api.calls()
	if len(calls) != 1 {
		t.Fatalf("got %d StartLiveTail calls, want 1 shared session", len(calls))
	}
	ids := calls[0].LogGroupIdentifiers
	if len(ids) != 2 {
		t.Fatalf("shared session has %d group ARNs, want 2: %v", len(ids), ids)
	}
	want := map[string]bool{
		"arn:aws:logs:us-east-1:111:log-group:group-a": true,
		"arn:aws:logs:us-east-1:111:log-group:group-b": true,
	}
	for _, id := range ids {
		if !want[id] {
			t.Errorf("unexpected group ARN %q", id)
		}
	}
}

// A registration after a batch has flushed forms the next batch: two
// sequential Stream calls (the second starts after the first returned) open
// two sessions.
func TestStreamLateRegistrationFormsNextBatch(t *testing.T) {
	api := &fakeAPI{}
	b := newTestBackend(api)

	if _, err := b.Stream(context.Background(), resolog.Source{Key: "a", LogGroup: "group-a"}); err == nil {
		t.Fatal("expected the fake API's error to surface")
	}
	if _, err := b.Stream(context.Background(), resolog.Source{Key: "b", LogGroup: "group-b"}); err == nil {
		t.Fatal("expected the fake API's error to surface")
	}
	if got := len(api.calls()); got != 2 {
		t.Errorf("got %d StartLiveTail calls, want 2 (one per batch)", got)
	}
}

// A group-wide source and a stream-specific source of the same group in one
// batch share a single UNFILTERED session (no LogStreamNames): the group is
// already streamed whole for the group-wide subscriber.
func TestStreamMixedWideAndStreamShareUnfilteredSession(t *testing.T) {
	api := &fakeAPI{}
	b := newTestBackend(api)
	b.window = 100 * time.Millisecond

	streamConcurrently(b,
		resolog.Source{Key: "wide", LogGroup: "g"},
		resolog.Source{Key: "narrow", LogGroup: "g", LogStream: "s-1"},
	)

	calls := api.calls()
	if len(calls) != 1 {
		t.Fatalf("got %d StartLiveTail calls, want 1", len(calls))
	}
	if got := calls[0].LogGroupIdentifiers; len(got) != 1 {
		t.Errorf("LogGroupIdentifiers = %v, want the one shared group", got)
	}
	if got := calls[0].LogStreamNames; len(got) != 0 {
		t.Errorf("LogStreamNames = %v, want none (unfiltered session)", got)
	}
}

// A stream-specific source alone still narrows its session by LogStreamNames,
// as the per-source implementation did.
func TestStreamStreamSpecificSourceNarrowsSession(t *testing.T) {
	api := &fakeAPI{}
	b := newTestBackend(api)
	if _, err := b.Stream(context.Background(), resolog.Source{LogGroup: "g", LogStream: "s-1"}); err == nil {
		t.Fatal("expected the fake API's error to surface")
	}
	in := api.lastIn()
	if in == nil {
		t.Fatal("no request recorded")
	}
	if len(in.LogStreamNames) != 1 || in.LogStreamNames[0] != "s-1" {
		t.Errorf("LogStreamNames = %v, want [s-1]", in.LogStreamNames)
	}
}

// When StartLiveTail fails, every source that would have shared the session
// fails — there is no per-source fallback (that would recreate the
// session-per-source pattern batching exists to avoid).
func TestStreamFailsAllSourcesOfAFailedSession(t *testing.T) {
	api := &fakeAPI{err: errors.New("boom")}
	b := newTestBackend(api)
	b.window = 100 * time.Millisecond

	errs := streamConcurrently(b,
		resolog.Source{Key: "a", LogGroup: "group-a"},
		resolog.Source{Key: "b", LogGroup: "group-b"},
	)
	for i, err := range errs {
		if err == nil || !errors.Is(err, api.err) {
			t.Errorf("source %d: err = %v, want the session's error", i, err)
		}
	}
	if got := len(api.calls()); got != 1 {
		t.Errorf("got %d StartLiveTail calls, want 1 (no per-source retry)", got)
	}
}

// The session-limit error carries actionable guidance and still unwraps to
// the SDK exception for callers that inspect it.
func TestStreamWrapsSessionLimitError(t *testing.T) {
	limitErr := &cwltypes.LimitExceededException{Message: aws.String("too many live tail sessions")}
	api := &fakeAPI{err: limitErr}
	b := newTestBackend(api)

	_, err := b.Stream(context.Background(), resolog.Source{LogGroup: "g"})
	if err == nil {
		t.Fatal("expected an error")
	}
	if want := "live tail session limit reached"; !strings.Contains(err.Error(), want) {
		t.Errorf("err = %q, want it to contain %q", err, want)
	}
	if want := "--backend poll"; !strings.Contains(err.Error(), want) {
		t.Errorf("err = %q, want it to suggest %q", err, want)
	}
	var unwrapped *cwltypes.LimitExceededException
	if !errors.As(err, &unwrapped) {
		t.Error("wrapped error should still unwrap to LimitExceededException")
	}
}

// wrapSessionErr must pass non-limit errors through untouched, and find the
// limit exception through wrapping (the SDK reports operation errors wrapped).
func TestWrapSessionErr(t *testing.T) {
	plain := errors.New("plain")
	if got := wrapSessionErr(plain); got != plain {
		t.Errorf("non-limit error should pass through, got %v", got)
	}
	wrapped := fmt.Errorf("operation error CloudWatch Logs: StartLiveTail: %w",
		&cwltypes.LimitExceededException{Message: aws.String("cap")})
	got := wrapSessionErr(wrapped)
	if !strings.Contains(got.Error(), "live tail session limit reached") {
		t.Errorf("wrapped limit error not detected: %v", got)
	}
	var limit *cwltypes.LimitExceededException
	if !errors.As(got, &limit) {
		t.Error("guidance wrapper must preserve the underlying exception")
	}
}

// A Stream call whose context dies while it waits for the batch must return
// promptly with the context's error, not hang until the window elapses.
func TestStreamReturnsOnContextCancelWhileWaiting(t *testing.T) {
	api := &fakeAPI{}
	b := newTestBackend(api)
	b.window = 10 * time.Second // long enough that only cancellation can end the wait

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := b.Stream(ctx, resolog.Source{LogGroup: "g"})
		done <- err
	}()
	time.Sleep(10 * time.Millisecond) // let Stream register
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stream did not return after context cancellation")
	}
}

// An unformable ARN (missing region/account) must fail synchronously, before
// the source ever joins a batch.
func TestStreamFailsFastWithoutRegionOrAccount(t *testing.T) {
	api := &fakeAPI{}
	b := New(api, "", "", func(b *Backend) { b.window = time.Millisecond })
	if _, err := b.Stream(context.Background(), resolog.Source{LogGroup: "g"}); err == nil {
		t.Fatal("expected an ARN error")
	}
	if got := len(api.calls()); got != 0 {
		t.Errorf("StartLiveTail called %d times, want 0", got)
	}
}

func TestConvertFoldsStreamForGroupWideSource(t *testing.T) {
	src := resolog.Source{Key: "g", Label: "mygroup", LogGroup: "g"} // no LogStream: group-wide
	e := cwltypes.LiveTailSessionLogEvent{
		Message:       aws.String("hello"),
		Timestamp:     aws.Int64(1700000000000),
		LogStreamName: aws.String("stream-7"),
	}
	got := convert(src, e)
	if got.Message != "hello" {
		t.Errorf("message = %q", got.Message)
	}
	if got.Source.Label != "mygroup stream-7" {
		t.Errorf("label = %q, want folded stream name", got.Source.Label)
	}
	if got.Source.Key == src.Key {
		t.Error("key should be specialized per stream for a group-wide source")
	}
	if got.Timestamp.UnixMilli() != 1700000000000 {
		t.Errorf("timestamp = %v", got.Timestamp)
	}
}

func TestArnForBuildsStartLiveTailARN(t *testing.T) {
	b := New(nil, "ap-northeast-1", "123456789012")
	got, err := b.arnFor("/aws/batch/job")
	if err != nil {
		t.Fatalf("arnFor: %v", err)
	}
	want := "arn:aws:logs:ap-northeast-1:123456789012:log-group:/aws/batch/job"
	if got != want {
		t.Errorf("arnFor = %q, want %q", got, want)
	}
	if got[len(got)-2:] == ":*" {
		t.Error("StartLiveTail ARN must not end with :*")
	}
}

func TestArnForPartitions(t *testing.T) {
	cases := map[string]string{
		"ap-northeast-1": "aws",
		"cn-north-1":     "aws-cn",
		"us-gov-west-1":  "aws-us-gov",
	}
	for region, part := range cases {
		got, err := New(nil, region, "111").arnFor("g")
		if err != nil {
			t.Fatalf("arnFor(%s): %v", region, err)
		}
		want := "arn:" + part + ":logs:" + region + ":111:log-group:g"
		if got != want {
			t.Errorf("region %s: arnFor = %q, want %q", region, got, want)
		}
	}
}

func TestArnForRequiresRegionAndAccount(t *testing.T) {
	if _, err := New(nil, "", "123").arnFor("g"); err == nil {
		t.Error("missing region should error")
	}
	if _, err := New(nil, "us-east-1", "").arnFor("g"); err == nil {
		t.Error("missing account should error")
	}
}

func TestConvertKeepsLabelForSingleStreamSource(t *testing.T) {
	src := resolog.Source{Key: "k", Label: "λ fn", LogGroup: "/aws/lambda/fn", LogStream: "2024/01/01/[$LATEST]abc"}
	e := cwltypes.LiveTailSessionLogEvent{Message: aws.String("x"), LogStreamName: aws.String("2024/01/01/[$LATEST]abc")}
	got := convert(src, e)
	if got.Source.Label != "λ fn" || got.Source.Key != "k" {
		t.Errorf("single-stream source should be untouched, got label=%q key=%q", got.Source.Label, got.Source.Key)
	}
}

// reopen is the retry loop relay hands a dead session's StartLiveTailInput
// to; the SDK event stream can't be faked (see the package doc comment and
// fakeAPI's comment), so these tests exercise reopen up to the API-call
// boundary: does it resend the same input, does it keep retrying through
// failures (including the session-limit error), and does it stop promptly on
// ctx cancellation. A full success-path reopen (a session that dies and comes
// back with pumpSession relaying again) is not tested for the same reason
// TestStream* never gets a live event stream: fakeAPI cannot return a
// StartLiveTailOutput with a working event stream, only an error.

// reopen must call StartLiveTail again with the exact input the dead session
// was opened with — the whole point of reopening is the SAME session plan.
func TestReopenRetriesWithSameInput(t *testing.T) {
	api := &fakeAPI{err: errors.New("still down")}
	b := New(api, "us-east-1", "111")
	b.reopenDelay = func(int) time.Duration { return time.Millisecond }

	in := &cwl.StartLiveTailInput{LogGroupIdentifiers: []string{"arn:aws:logs:us-east-1:111:log-group:g"}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err := b.reopen(ctx, in)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("reopen err = %v, want context.DeadlineExceeded", err)
	}

	calls := api.calls()
	if len(calls) < 2 {
		t.Fatalf("got %d StartLiveTail calls, want at least 2 (retried)", len(calls))
	}
	for i, got := range calls {
		if len(got.LogGroupIdentifiers) != 1 || got.LogGroupIdentifiers[0] != in.LogGroupIdentifiers[0] {
			t.Errorf("call %d: LogGroupIdentifiers = %v, want %v (same session input every retry)", i, got.LogGroupIdentifiers, in.LogGroupIdentifiers)
		}
	}
}

// A session-limit error must not stop retries — slots can free up — nor
// tighten the loop into busy-retrying; it is just another failure the backoff
// governs.
func TestReopenKeepsRetryingThroughSessionLimitError(t *testing.T) {
	limitErr := &cwltypes.LimitExceededException{Message: aws.String("cap")}
	api := &fakeAPI{err: limitErr}
	b := New(api, "us-east-1", "111")
	b.reopenDelay = func(int) time.Duration { return time.Millisecond }

	in := &cwl.StartLiveTailInput{LogGroupIdentifiers: []string{"arn:aws:logs:us-east-1:111:log-group:g"}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err := b.reopen(ctx, in)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("reopen err = %v, want context.DeadlineExceeded", err)
	}
	if got := len(api.calls()); got < 2 {
		t.Errorf("got %d StartLiveTail calls through a session-limit error, want at least 2", got)
	}
}

// reopen must return promptly (not wait out the full backoff) once ctx is
// cancelled mid-retry, and must not busy-loop: with a long per-attempt delay,
// only one or two calls should happen before cancellation lands.
func TestReopenStopsPromptlyOnCancel(t *testing.T) {
	api := &fakeAPI{err: errors.New("down")}
	b := New(api, "us-east-1", "111")
	b.reopenDelay = func(int) time.Duration { return 5 * time.Second } // long enough that only cancel ends the wait

	in := &cwl.StartLiveTailInput{LogGroupIdentifiers: []string{"arn:aws:logs:us-east-1:111:log-group:g"}}
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		_, err := b.reopen(ctx, in)
		done <- err
	}()
	time.Sleep(10 * time.Millisecond) // let the first attempt fail and enter the backoff wait
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("reopen err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reopen did not return promptly after ctx cancellation")
	}
	if got := len(api.calls()); got != 1 {
		t.Errorf("got %d StartLiveTail calls before cancellation, want 1 (no busy-retry)", got)
	}
}

// WithNotify's callback must be reachable and independent per Backend (no
// shared state); this only verifies wiring, since the full drop/reopen
// notify sequence lives in relay, which needs a real event stream to drive
// (see the package doc comment).
func TestWithNotifyWiring(t *testing.T) {
	var got []string
	var mu sync.Mutex
	notify := func(msg string) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, msg)
	}
	b := New(&fakeAPI{}, "us-east-1", "111", WithNotify(notify))
	b.notifyf("hello")
	b.notifyf("world")

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 || got[0] != "hello" || got[1] != "world" {
		t.Errorf("notify calls = %v, want [hello world]", got)
	}
}

// Without WithNotify, notifyf must be a silent no-op (never panic on a nil
// callback).
func TestNotifyfNoopWithoutWithNotify(t *testing.T) {
	b := New(&fakeAPI{}, "us-east-1", "111")
	b.notifyf("should not panic")
}

package resolog

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestFilterSinkKeepsOnlyMatching(t *testing.T) {
	in := make(chan Event, 3)
	in <- Event{Message: "hello ERROR world"}
	in <- Event{Message: "all good"}
	in <- Event{Message: "another ERROR here"}
	close(in)

	sink := &collectSink{}
	f := FilterSink{Inner: sink, Keep: func(e Event) bool { return strings.Contains(e.Message, "ERROR") }}
	if err := f.Consume(context.Background(), in); err != nil {
		t.Fatal(err)
	}

	if len(sink.events) != 2 {
		t.Fatalf("got %d events, want 2", len(sink.events))
	}
	for _, e := range sink.events {
		if !strings.Contains(e.Message, "ERROR") {
			t.Errorf("unexpected event reached Inner: %q", e.Message)
		}
	}
}

// A nil Keep must behave as pass-through (keep everything).
func TestFilterSinkNilKeepPassesEverything(t *testing.T) {
	in := make(chan Event, 2)
	in <- Event{Message: "a"}
	in <- Event{Message: "b"}
	close(in)

	sink := &collectSink{}
	f := FilterSink{Inner: sink}
	if err := f.Consume(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if len(sink.events) != 2 {
		t.Errorf("got %d events, want 2", len(sink.events))
	}
}

// Inner's error must propagate back out of Consume.
func TestFilterSinkPropagatesInnerError(t *testing.T) {
	in := make(chan Event, 1)
	in <- Event{Message: "x"}
	close(in)

	wantErr := errFromInner
	f := FilterSink{Inner: errSink{err: wantErr}, Keep: func(Event) bool { return true }}
	if err := f.Consume(context.Background(), in); err != wantErr {
		t.Errorf("err = %v, want %v", err, wantErr)
	}
}

// On ctx cancellation, Consume must return promptly rather than hang, and must
// close the intermediate channel so Inner's goroutine can exit.
func TestFilterSinkClosesOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan Event) // unbuffered: never sends, so Consume blocks until cancel
	sink := &collectSink{}

	done := make(chan error, 1)
	go func() { done <- (FilterSink{Inner: sink, Keep: func(Event) bool { return true }}).Consume(ctx, events) }()

	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Errorf("err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Consume did not return promptly after cancel")
	}
}

// TestFilterSinkComposesOutsideSortingSink checks the composition the CLI
// relies on: FilterSink wraps SortingSink, so dropped events never enter the
// sort buffer, and the survivors still print in time order.
func TestFilterSinkComposesOutsideSortingSink(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0)
	in := make(chan Event, 4)
	in <- Event{Timestamp: t0.Add(2 * time.Second), Message: "keep-b"}
	in <- Event{Timestamp: t0, Message: "drop-a"}
	in <- Event{Timestamp: t0.Add(3 * time.Second), Message: "drop-c"}
	in <- Event{Timestamp: t0.Add(1 * time.Second), Message: "keep-a"}
	close(in)

	inner := &collectSink{}
	// Limit 2: exactly the number of kept events. If a drop reached the sort
	// buffer first, this would trip the limit error instead of succeeding.
	sorting := SortingSink{Inner: inner, Limit: 2}
	f := FilterSink{Inner: sorting, Keep: func(e Event) bool { return strings.HasPrefix(e.Message, "keep-") }}

	if err := f.Consume(context.Background(), in); err != nil {
		t.Fatalf("Consume: %v", err)
	}

	if len(inner.events) != 2 {
		t.Fatalf("got %d events, want 2 (drops must not reach the sort buffer)", len(inner.events))
	}
	if inner.events[0].Message != "keep-a" || inner.events[1].Message != "keep-b" {
		t.Errorf("order = %+v, want [keep-a keep-b] (time order preserved)", inner.events)
	}
}

var errFromInner = context.DeadlineExceeded // reuse a stdlib sentinel to avoid declaring a new error type

// errSink always returns err from Consume, draining the channel first so the
// producer side (FilterSink) doesn't block trying to send.
type errSink struct{ err error }

func (s errSink) Consume(ctx context.Context, events <-chan Event) error {
	for {
		select {
		case <-ctx.Done():
			return s.err
		case _, ok := <-events:
			if !ok {
				return s.err
			}
		}
	}
}

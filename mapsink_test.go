package resolog

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestMapSinkAppliesMap(t *testing.T) {
	in := make(chan Event, 2)
	in <- Event{Message: "a"}
	in <- Event{Message: "b"}
	close(in)

	sink := &collectSink{}
	m := MapSink{Inner: sink, Map: func(e Event) Event {
		e.Message = strings.ToUpper(e.Message)
		return e
	}}
	if err := m.Consume(context.Background(), in); err != nil {
		t.Fatal(err)
	}

	if len(sink.events) != 2 || sink.events[0].Message != "A" || sink.events[1].Message != "B" {
		t.Errorf("got %+v, want messages A then B", sink.events)
	}
}

// A nil Map must behave as identity (forward everything unchanged).
func TestMapSinkNilMapPassesThrough(t *testing.T) {
	in := make(chan Event, 1)
	in <- Event{Message: "raw"}
	close(in)

	sink := &collectSink{}
	if err := (MapSink{Inner: sink}).Consume(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if len(sink.events) != 1 || sink.events[0].Message != "raw" {
		t.Errorf("got %+v, want the event unchanged", sink.events)
	}
}

// Inner's error must propagate back out of Consume.
func TestMapSinkPropagatesInnerError(t *testing.T) {
	in := make(chan Event, 1)
	in <- Event{Message: "x"}
	close(in)

	wantErr := errFromInner
	m := MapSink{Inner: errSink{err: wantErr}, Map: func(e Event) Event { return e }}
	if err := m.Consume(context.Background(), in); err != wantErr {
		t.Errorf("err = %v, want %v", err, wantErr)
	}
}

// On ctx cancellation, Consume must return promptly rather than hang, and must
// close the intermediate channel so Inner's goroutine can exit.
func TestMapSinkClosesOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan Event) // unbuffered: never sends, so Consume blocks until cancel
	sink := &collectSink{}

	done := make(chan error, 1)
	go func() { done <- (MapSink{Inner: sink, Map: func(e Event) Event { return e }}).Consume(ctx, events) }()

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

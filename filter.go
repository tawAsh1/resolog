package resolog

import "context"

// FilterSink wraps another Sink and forwards only events Keep accepts. It is
// the client-side counterpart to a Backend's server-side filter pattern (e.g.
// --grep vs. --filter in the CLI): every event still flows through the
// pipeline, but only the ones Keep returns true for reach Inner.
//
// Composition order matters when FilterSink wraps a SortingSink: put FilterSink
// on the outside (Tail's sink = FilterSink{Inner: sortingSink, ...}) so dropped
// events never occupy space in the sort buffer, rather than the other way
// around.
type FilterSink struct {
	Inner Sink
	Keep  func(Event) bool
}

// Consume implements Sink. It mirrors SortingSink.Consume's discipline: relay
// the kept subset of events to Inner via an intermediate channel that this
// method owns and closes, then wait for Inner.Consume to return.
//
// On ctx cancellation, Consume still closes out and waits for Inner to unwind
// (as SortingSink waits for its flush) before returning, but reports ctx.Err()
// rather than whatever Inner returned — cancellation is the authoritative
// reason Consume is ending.
func (f FilterSink) Consume(ctx context.Context, events <-chan Event) error {
	out := make(chan Event)
	done := make(chan error, 1)
	go func() { done <- f.Inner.Consume(ctx, out) }()

	for {
		select {
		case <-ctx.Done():
			close(out)
			<-done
			return ctx.Err()
		case ev, ok := <-events:
			if !ok {
				close(out)
				return <-done
			}
			if f.Keep == nil || f.Keep(ev) {
				select {
				case out <- ev:
				case <-ctx.Done():
					close(out)
					<-done
					return ctx.Err()
				}
			}
		}
	}
}

package resolog

import "context"

// MapSink wraps another Sink and passes every event through Map before
// forwarding it to Inner. It is the transformation counterpart to FilterSink:
// where FilterSink decides whether an event proceeds, MapSink decides what it
// looks like when it does (the CLI's --fields JSON-field extraction is the
// motivating consumer). A nil Map forwards events unchanged.
type MapSink struct {
	Inner Sink
	Map   func(Event) Event
}

// Consume implements Sink. It mirrors FilterSink.Consume's discipline: relay
// the (mapped) events to Inner via an intermediate channel that this method
// owns and closes, then wait for Inner.Consume to return.
//
// On ctx cancellation, Consume still closes out and waits for Inner to unwind
// before returning, but reports ctx.Err() rather than whatever Inner returned
// — cancellation is the authoritative reason Consume is ending.
func (m MapSink) Consume(ctx context.Context, events <-chan Event) error {
	out := make(chan Event)
	done := make(chan error, 1)
	go func() { done <- m.Inner.Consume(ctx, out) }()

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
			if m.Map != nil {
				ev = m.Map(ev)
			}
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

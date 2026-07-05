package resolog

import (
	"context"
	"encoding/json"
	"io"
	"time"
)

// JSONSink is a Sink that writes one compact JSON object per event, one per
// line (JSON Lines) — the machine-readable counterpart to the Renderer, for
// piping into jq and friends. It is the canonical "supply your own Sink"
// example the Sink contract mentions.
//
// The field order and naming are stable and part of the output contract:
//
//	{"time":"...","group":"...","stream":"...","label":"...","message":"..."}
//
// time is the event's reported timestamp in RFC3339Nano, falling back to its
// ingestion time when the former is absent — the same rule the Renderer and
// SortingSink apply. stream is omitted when the source is group-wide (no
// single stream).
type JSONSink struct {
	// W is where lines are written. Must be non-nil.
	W io.Writer
}

// jsonEvent fixes the encoded field order and names; see the JSONSink godoc.
type jsonEvent struct {
	Time    string `json:"time"`
	Group   string `json:"group"`
	Stream  string `json:"stream,omitempty"`
	Label   string `json:"label"`
	Message string `json:"message"`
}

// Consume implements Sink.
func (s JSONSink) Consume(ctx context.Context, events <-chan Event) error {
	enc := json.NewEncoder(s.W) // Encode appends the newline, one object per line
	// Log messages are not HTML: "<", ">", "&" must survive verbatim rather
	// than as \u003c escapes.
	enc.SetEscapeHTML(false)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-events:
			if !ok {
				return nil
			}
			if err := enc.Encode(jsonEvent{
				Time:    eventTime(ev).Format(time.RFC3339Nano),
				Group:   ev.Source.LogGroup,
				Stream:  ev.Source.LogStream,
				Label:   ev.Source.Label,
				Message: ev.Message,
			}); err != nil {
				return err
			}
		}
	}
}

package resolog

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestJSONSinkEncodesOneObjectPerLine(t *testing.T) {
	ts := time.Date(2026, 7, 5, 9, 0, 0, 123456789, time.UTC)
	in := make(chan Event, 2)
	in <- Event{
		Source:    Source{LogGroup: "/my/group", LogStream: "s-1", Label: "app"},
		Timestamp: ts,
		Message:   `hello "world"`,
	}
	in <- Event{
		Source:    Source{LogGroup: "/my/group", LogStream: "s-2", Label: "app"},
		Timestamp: ts.Add(time.Second),
		Message:   "a <tag> & more", // HTML escaping is off: must survive verbatim
	}
	close(in)

	var buf bytes.Buffer
	if err := (JSONSink{W: &buf}).Consume(context.Background(), in); err != nil {
		t.Fatal(err)
	}

	want := `{"time":"2026-07-05T09:00:00.123456789Z","group":"/my/group","stream":"s-1","label":"app","message":"hello \"world\""}` + "\n" +
		`{"time":"2026-07-05T09:00:01.123456789Z","group":"/my/group","stream":"s-2","label":"app","message":"a <tag> & more"}` + "\n"
	if got := buf.String(); got != want {
		t.Errorf("output:\n%s\nwant:\n%s", got, want)
	}
}

// An empty LogStream (group-wide source) must be omitted, not emitted as "".
func TestJSONSinkOmitsEmptyStream(t *testing.T) {
	in := make(chan Event, 1)
	in <- Event{Source: Source{LogGroup: "g", Label: "l"}, Timestamp: time.Unix(0, 0).UTC(), Message: "m"}
	close(in)

	var buf bytes.Buffer
	if err := (JSONSink{W: &buf}).Consume(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), `"stream"`) {
		t.Errorf("empty stream should be omitted, got %s", buf.String())
	}
}

// Without a Timestamp the encoded time must fall back to Ingestion, matching
// the Renderer and SortingSink.
func TestJSONSinkFallsBackToIngestion(t *testing.T) {
	ing := time.Date(2026, 7, 5, 10, 0, 0, 0, time.UTC)
	in := make(chan Event, 1)
	in <- Event{Source: Source{LogGroup: "g"}, Ingestion: ing, Message: "m"}
	close(in)

	var buf bytes.Buffer
	if err := (JSONSink{W: &buf}).Consume(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), `"time":"2026-07-05T10:00:00Z"`) {
		t.Errorf("time should fall back to ingestion, got %s", buf.String())
	}
}

// failWriter fails every write.
type failWriter struct{ err error }

func (w failWriter) Write([]byte) (int, error) { return 0, w.err }

// A write failure must propagate out of Consume instead of being swallowed.
func TestJSONSinkPropagatesWriteError(t *testing.T) {
	in := make(chan Event, 1)
	in <- Event{Message: "m"}
	close(in)

	wantErr := errors.New("disk full")
	err := (JSONSink{W: failWriter{err: wantErr}}).Consume(context.Background(), in)
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Errorf("err = %v, want the writer's error", err)
	}
}

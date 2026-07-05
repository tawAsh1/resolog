package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/tawAsh1/resolog"
)

func sampleRefs() []resolog.ResourceRef {
	return []resolog.ResourceRef{
		{
			Scheme:    "sfn-execution",
			Ref:       "arn:aws:states:us-east-1:111:execution:sm:run-1",
			Label:     "run-1",
			Status:    "RUNNING",
			StartedAt: time.Date(2026, 7, 5, 9, 0, 0, 0, time.UTC),
		},
		{
			Scheme: "sfn-execution",
			Ref:    "arn:aws:states:us-east-1:111:execution:sm:run-2",
			Label:  "run-2",
			Status: "SUCCEEDED",
			// No StartedAt: the column must show a dash.
		},
	}
}

func TestRefLines(t *testing.T) {
	lines := refLines(sampleRefs())
	if len(lines) != 2 {
		t.Fatalf("got %d lines, want 2: %q", len(lines), lines)
	}
	// Same columns as ls: STATUS, STARTED, LABEL (REF).
	if !strings.HasPrefix(lines[0], "RUNNING") ||
		!strings.Contains(lines[0], "2026-07-05T09:00:00Z") ||
		!strings.Contains(lines[0], "run-1  (arn:aws:states:us-east-1:111:execution:sm:run-1)") {
		t.Errorf("lines[0] = %q", lines[0])
	}
	// Unset StartedAt renders as a dash, like ls.
	if !strings.HasPrefix(lines[1], "SUCCEEDED") || !strings.Contains(lines[1], "  -  ") {
		t.Errorf("lines[1] = %q", lines[1])
	}
}

func TestLineIndex(t *testing.T) {
	lines := refLines(sampleRefs())
	if i, ok := lineIndex(lines[1], lines); !ok || i != 1 {
		t.Errorf("lineIndex(lines[1]) = (%d, %v), want (1, true)", i, ok)
	}
	if _, ok := lineIndex("not a line", lines); ok {
		t.Error("lineIndex accepted an unknown line")
	}
}

func TestPickFzfSelectsRef(t *testing.T) {
	refs := sampleRefs()
	lines := refLines(refs)

	var gotPrompt string
	var gotLines []string
	orig := fzfRun
	defer func() { fzfRun = orig }()
	fzfRun = func(ctx context.Context, prompt string, in []string) (string, int, error) {
		gotPrompt, gotLines = prompt, in
		return in[1], 0, nil
	}

	ref, err := pickFzf(context.Background(), "sfn-execution", refs, lines)
	if err != nil {
		t.Fatal(err)
	}
	if ref != refs[1].Ref {
		t.Errorf("picked %q, want %q", ref, refs[1].Ref)
	}
	if gotPrompt != "sfn-execution" {
		t.Errorf("prompt = %q, want the scheme", gotPrompt)
	}
	if len(gotLines) != 2 || gotLines[0] != lines[0] {
		t.Errorf("fzf was fed %q, want the ref lines", gotLines)
	}
}

func TestPickFzfExitCodes(t *testing.T) {
	refs := sampleRefs()
	lines := refLines(refs)
	orig := fzfRun
	defer func() { fzfRun = orig }()

	cases := []struct {
		code    int
		wantErr string
	}{
		{130, "pick aborted"},
		{1, "nothing selected"},
		{2, "fzf exited 2"},
	}
	for _, c := range cases {
		fzfRun = func(ctx context.Context, prompt string, in []string) (string, int, error) {
			return "", c.code, nil
		}
		_, err := pickFzf(context.Background(), "s", refs, lines)
		if err == nil || err.Error() != c.wantErr {
			t.Errorf("exit code %d: err = %v, want %q", c.code, err, c.wantErr)
		}
	}
}

func TestPickFzfUnknownLine(t *testing.T) {
	refs := sampleRefs()
	orig := fzfRun
	defer func() { fzfRun = orig }()
	fzfRun = func(ctx context.Context, prompt string, in []string) (string, int, error) {
		return "garbage the finder never printed", 0, nil
	}
	if _, err := pickFzf(context.Background(), "s", refs, refLines(refs)); err == nil {
		t.Fatal("expected an error for an unknown selection line")
	}
}

func TestPickNumbered(t *testing.T) {
	refs := sampleRefs()
	cases := []struct {
		name    string
		input   string
		want    int
		wantErr bool
	}{
		{"first try", "1\n", 0, false},
		{"whitespace tolerated", "  2 \n", 1, false},
		{"garbage then valid", "huh\n2\n", 1, false},
		{"out of range then valid", "7\n1\n", 0, false},
		{"zero then valid", "0\n2\n", 1, false},
		{"immediate EOF aborts", "", 0, true},
		{"garbage then EOF aborts", "nope\n", 0, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var out strings.Builder
			got, err := pickNumbered(strings.NewReader(c.input), &out, refs)
			if c.wantErr {
				if err == nil {
					t.Fatalf("expected an abort error, got index %d", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Errorf("picked index %d, want %d", got, c.want)
			}
			// The numbered table and the prompt must both have been printed.
			if !strings.Contains(out.String(), "pick [1-2]: ") {
				t.Errorf("prompt missing from output: %q", out.String())
			}
			if !strings.Contains(out.String(), "run-1") {
				t.Errorf("table missing from output: %q", out.String())
			}
		})
	}
}

// TestPickNumberedRepromptMessage checks the invalid input path mentions the
// rejected value before re-prompting.
func TestPickNumberedRepromptMessage(t *testing.T) {
	var out strings.Builder
	if _, err := pickNumbered(strings.NewReader("bogus\n1\n"), &out, sampleRefs()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), `invalid choice "bogus"`) {
		t.Errorf("output = %q, want an invalid-choice message", out.String())
	}
	if strings.Count(out.String(), "pick [1-2]: ") != 2 {
		t.Errorf("output = %q, want exactly two prompts", out.String())
	}
}

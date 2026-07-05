// pick implements `resolog pick <scheme> [filter] [tail flags]` — the
// "list -> pick -> tail" flow the resolog.Lister contract promises: list the
// refs a scheme can enumerate (exactly like ls), choose one interactively,
// and tail it (exactly like a plain tail) in one step.
//
// The selection UI deliberately adds ZERO dependencies: this module ships
// attested binaries and keeps its dependency graph lean, and a TUI
// fuzzy-finder library would drag in tcell and friends. Instead, fzf is used
// when it is already on $PATH and the session is interactive; otherwise a
// numbered prompt on stderr does the job. Everything interactive goes to
// stderr so stdout stays clean for the tailed logs (and future scripting).
package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"

	"golang.org/x/term"

	"github.com/tawAsh1/resolog"
)

// runPick lists a scheme's refs, has the user choose one, and tails it. Flags
// come first (standard flag parsing stops at the first positional), then
// `<scheme> [filter]`.
func runPick(argv []string) error {
	f := newTailFlags("resolog pick")
	if err := f.fs.Parse(argv); err != nil {
		return err
	}
	args := f.fs.Args()
	if len(args) < 1 || len(args) > 2 {
		f.fs.Usage()
		return errors.New("usage: resolog pick [flags] <scheme> [filter]")
	}
	scheme := args[0]
	filter := ""
	if len(args) == 2 {
		filter = args[1]
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg := loadConfig(ctx)
	resolvers := buildResolvers(cfg)
	resolver, ok := resolvers[scheme]
	if !ok {
		return fmt.Errorf("unknown or unavailable scheme %q", scheme)
	}
	lister, ok := resolver.(resolog.Lister)
	if !ok {
		return fmt.Errorf("scheme %q does not support listing", scheme)
	}

	refs, err := lister.List(ctx, filter)
	if err != nil {
		return err
	}
	if len(refs) == 0 {
		return errors.New("no matches")
	}

	ref, err := pickRef(ctx, scheme, refs)
	if err != nil {
		return err
	}

	return tailRef(ctx, f, cfg, resolvers, scheme+":"+ref)
}

// pickRef has the user choose one of refs: through fzf when it is installed
// and the session is interactive, else through a numbered stderr prompt.
func pickRef(ctx context.Context, scheme string, refs []resolog.ResourceRef) (string, error) {
	lines := refLines(refs)
	if fzfAvailable() {
		return pickFzf(ctx, scheme, refs, lines)
	}
	idx, err := pickNumbered(os.Stdin, os.Stderr, refs)
	if err != nil {
		return "", err
	}
	return refs[idx].Ref, nil
}

// fzfAvailable reports whether the fzf path is usable: the binary is on $PATH
// and both stdin and stderr are terminals (fzf reads keys from the terminal
// and draws its finder on stderr).
func fzfAvailable() bool {
	if _, err := exec.LookPath("fzf"); err != nil {
		return false
	}
	return term.IsTerminal(int(os.Stdin.Fd())) && term.IsTerminal(int(os.Stderr.Fd()))
}

// fzfRun pipes lines to fzf and returns the selected line and fzf's exit code
// (0 selected, 1 no match, 2 error, 130 aborted). It is a func var so tests
// can stub the invocation without a real fzf run.
var fzfRun = func(ctx context.Context, prompt string, lines []string) (selected string, exitCode int, err error) {
	cmd := exec.CommandContext(ctx, "fzf", "--prompt", prompt+"> ")
	cmd.Stdin = strings.NewReader(strings.Join(lines, "\n") + "\n")
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = os.Stderr // fzf draws its finder UI on stderr
	if err := cmd.Run(); err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return "", ee.ExitCode(), nil
		}
		return "", 0, err
	}
	return strings.TrimRight(out.String(), "\n"), 0, nil
}

// pickFzf runs the fzf selection and maps the chosen line back to its ref.
func pickFzf(ctx context.Context, scheme string, refs []resolog.ResourceRef, lines []string) (string, error) {
	sel, code, err := fzfRun(ctx, scheme, lines)
	if err != nil {
		return "", fmt.Errorf("fzf: %w", err)
	}
	switch code {
	case 0:
	case 1:
		return "", errors.New("nothing selected")
	case 130:
		return "", errors.New("pick aborted")
	default:
		return "", fmt.Errorf("fzf exited %d", code)
	}
	idx, ok := lineIndex(sel, lines)
	if !ok {
		return "", fmt.Errorf("fzf returned an unknown line %q", sel)
	}
	return refs[idx].Ref, nil
}

// refLines renders refs into the same aligned STATUS/STARTED/REF columns ls
// prints, one line per ref, index-aligned with refs — the lines fed to fzf.
func refLines(refs []resolog.ResourceRef) []string {
	var buf bytes.Buffer
	w := tabwriter.NewWriter(&buf, 0, 2, 2, ' ', 0)
	for _, r := range refs {
		status, started, label := refColumns(r)
		fmt.Fprintf(w, "%s\t%s\t%s\n", status, started, label)
	}
	w.Flush()
	return strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
}

// lineIndex maps a line fzf returned back to its index in lines.
func lineIndex(sel string, lines []string) (int, bool) {
	for i, l := range lines {
		if l == sel {
			return i, true
		}
	}
	return 0, false
}

// pickNumbered prints a numbered table of refs to out and reads a 1-based
// choice from in, re-prompting on out-of-range or unparseable input. EOF
// aborts. Returns the zero-based index into refs.
func pickNumbered(in io.Reader, out io.Writer, refs []resolog.ResourceRef) (int, error) {
	w := tabwriter.NewWriter(out, 0, 2, 2, ' ', 0)
	fmt.Fprintln(w, "#\tSTATUS\tSTARTED\tREF")
	for i, r := range refs {
		status, started, label := refColumns(r)
		fmt.Fprintf(w, "%d\t%s\t%s\t%s\n", i+1, status, started, label)
	}
	w.Flush()

	sc := bufio.NewScanner(in)
	for {
		fmt.Fprintf(out, "pick [1-%d]: ", len(refs))
		if !sc.Scan() {
			if err := sc.Err(); err != nil {
				return 0, err
			}
			return 0, errors.New("pick aborted")
		}
		text := strings.TrimSpace(sc.Text())
		n, err := strconv.Atoi(text)
		if err == nil && n >= 1 && n <= len(refs) {
			return n - 1, nil
		}
		fmt.Fprintf(out, "invalid choice %q\n", text)
	}
}

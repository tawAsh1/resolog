package main

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/tawAsh1/resolog"
	"github.com/tawAsh1/resolog/resolver/batch"
	"github.com/tawAsh1/resolog/resolver/batchqueue"
	"github.com/tawAsh1/resolog/resolver/cfnstack"
	"github.com/tawAsh1/resolog/resolver/codebuild"
	"github.com/tawAsh1/resolog/resolver/ecs"
	"github.com/tawAsh1/resolog/resolver/ecsservice"
	"github.com/tawAsh1/resolog/resolver/lambda"
	"github.com/tawAsh1/resolog/resolver/loggroup"
	"github.com/tawAsh1/resolog/resolver/sfn"
	"github.com/tawAsh1/resolog/resolver/sfnmachine"
)

// resolvers is the set of known schemes, sans AWS clients — splitRef only needs
// the keys.
func testResolvers() map[string]resolog.Resolver {
	return map[string]resolog.Resolver{
		loggroup.Scheme:   nil,
		batch.Scheme:      nil,
		sfn.Scheme:        nil,
		lambda.Scheme:     nil,
		ecs.Scheme:        nil,
		sfnmachine.Scheme: nil,
		batchqueue.Scheme: nil,
		ecsservice.Scheme: nil,
		codebuild.Scheme:  nil,
		cfnstack.Scheme:   nil,
	}
}

func TestSplitRef(t *testing.T) {
	cases := []struct {
		name, arg, scheme, ref string
	}{
		// Raw ARNs dispatch by service, ref keeps the ARN.
		{"ecs arn", "arn:aws:ecs:us-east-1:111:task/prod/abc", ecs.Scheme, "arn:aws:ecs:us-east-1:111:task/prod/abc"},
		{"sfn execution arn", "arn:aws:states:us-east-1:111:execution:sm:run", sfn.Scheme, "arn:aws:states:us-east-1:111:execution:sm:run"},
		{"lambda arn", "arn:aws:lambda:us-east-1:111:function:my-fn", lambda.Scheme, "arn:aws:lambda:us-east-1:111:function:my-fn"},
		{"lambda arn with qualifier", "arn:aws:lambda:us-east-1:111:function:my-fn:PROD", lambda.Scheme, "arn:aws:lambda:us-east-1:111:function:my-fn:PROD"},
		// Batch keys off the bare job id.
		{"batch arn", "arn:aws:batch:us-east-1:111:job/abc-123", batch.Scheme, "abc-123"},
		// Log-group ARN reduces to the bare group name.
		{"logs arn", "arn:aws:logs:us-east-1:111:log-group:/my/group:*", loggroup.Scheme, "/my/group"},
		// A state-machine ARN dispatches to sfnmachine, which resolves its most
		// recent execution.
		{"sfn state machine arn", "arn:aws:states:us-east-1:111:stateMachine:sm", sfnmachine.Scheme, "arn:aws:states:us-east-1:111:stateMachine:sm"},
		// An ECS service ARN dispatches to ecsservice.
		{"ecs service arn", "arn:aws:ecs:us-east-1:111:service/prod/my-svc", ecsservice.Scheme, "arn:aws:ecs:us-east-1:111:service/prod/my-svc"},
		// A CodeBuild build ARN dispatches to codebuild.
		{"codebuild arn", "arn:aws:codebuild:us-east-1:111:build/proj:abc-uuid", codebuild.Scheme, "arn:aws:codebuild:us-east-1:111:build/proj:abc-uuid"},
		// A CloudFormation stack ARN dispatches to cfnstack, ref keeps the ARN
		// (ListStackResources accepts it as StackName).
		{"cloudformation stack arn", "arn:aws:cloudformation:us-east-1:111:stack/my-stack/abc-uuid", cfnstack.Scheme, "arn:aws:cloudformation:us-east-1:111:stack/my-stack/abc-uuid"},
		{"cfn-stack shorthand", "cfn-stack:my-stack", cfnstack.Scheme, "my-stack"},
		// Explicit scheme shorthand still works.
		{"explicit scheme", "batch-job:abc-123", batch.Scheme, "abc-123"},
		{"ecs cluster/id shorthand", "ecs-task:prod/abc", ecs.Scheme, "prod/abc"},
		{"batch queue shorthand", "batch-queue:my-queue", batchqueue.Scheme, "my-queue"},
		{"ecs service shorthand", "ecs-service:prod/my-svc", ecsservice.Scheme, "prod/my-svc"},
		{"codebuild build id shorthand", "codebuild:proj:abc-uuid", codebuild.Scheme, "proj:abc-uuid"},
		{"codebuild project name shorthand", "codebuild:my-project", codebuild.Scheme, "my-project"},
		// Bare names.
		{"bare log group", "/aws/lambda/my-fn", loggroup.Scheme, "/aws/lambda/my-fn"},
		{"log-group with stream", "log-group:/my/group:my-stream", loggroup.Scheme, "/my/group:my-stream"},
	}
	rs := testResolvers()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			scheme, ref := splitRef(c.arg, rs)
			if scheme != c.scheme || ref != c.ref {
				t.Errorf("splitRef(%q) = (%q, %q), want (%q, %q)", c.arg, scheme, ref, c.scheme, c.ref)
			}
		})
	}
}

// TestParseTimeRef exercises every accepted --since/--until form against a
// fixed "now" so results are deterministic.
func TestParseTimeRef(t *testing.T) {
	now := time.Date(2026, 7, 5, 14, 30, 0, 0, time.Local)

	cases := []struct {
		name string
		in   string
		want time.Time
	}{
		{"empty is unset", "", time.Time{}},
		{"duration minutes", "10m", now.Add(-10 * time.Minute)},
		{"duration hour+minutes", "1h30m", now.Add(-90 * time.Minute)},
		{"rfc3339", "2026-07-05T14:03:00+09:00", time.Date(2026, 7, 5, 14, 3, 0, 0, time.FixedZone("", 9*60*60))},
		{"date-time T with seconds", "2026-07-05T09:00:00", time.Date(2026, 7, 5, 9, 0, 0, 0, time.Local)},
		{"date-time T without seconds", "2026-07-05T09:00", time.Date(2026, 7, 5, 9, 0, 0, 0, time.Local)},
		{"date-time space with seconds", "2026-07-05 09:00:00", time.Date(2026, 7, 5, 9, 0, 0, 0, time.Local)},
		{"date-time space without seconds", "2026-07-05 09:00", time.Date(2026, 7, 5, 9, 0, 0, 0, time.Local)},
		{"time-of-day with seconds", "09:00:00", time.Date(2026, 7, 5, 9, 0, 0, 0, time.Local)},
		{"time-of-day without seconds", "09:00", time.Date(2026, 7, 5, 9, 0, 0, 0, time.Local)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := parseTimeRef(c.in, now)
			if err != nil {
				t.Fatalf("parseTimeRef(%q) error: %v", c.in, err)
			}
			if !got.Equal(c.want) {
				t.Errorf("parseTimeRef(%q) = %v, want %v", c.in, got, c.want)
			}
		})
	}
}

// TestParseTimeRefRejectsGarbage checks that an unparseable value returns a
// helpful error rather than silently falling back to the zero time.
func TestParseTimeRefRejectsGarbage(t *testing.T) {
	_, err := parseTimeRef("not-a-time", time.Now())
	if err == nil {
		t.Fatal("expected an error for an unparseable time reference")
	}
	if !strings.Contains(err.Error(), "not-a-time") {
		t.Errorf("error %q should mention the bad input", err)
	}
}

func TestParseFieldPaths(t *testing.T) {
	paths, err := parseFieldPaths("level, log.msg ,count")
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{{"level"}, {"log", "msg"}, {"count"}}
	if len(paths) != len(want) {
		t.Fatalf("got %d paths, want %d", len(paths), len(want))
	}
	for i := range want {
		if strings.Join(paths[i], "/") != strings.Join(want[i], "/") {
			t.Errorf("path[%d] = %v, want %v", i, paths[i], want[i])
		}
	}
	if _, err := parseFieldPaths(" , "); err == nil {
		t.Error("an all-empty spec should error")
	}
}

// TestExtractFields covers extraction, formatting of each JSON value kind, and
// the pass-through cases that keep off-schema lines visible.
func TestExtractFields(t *testing.T) {
	mustPaths := func(spec string) [][]string {
		t.Helper()
		p, err := parseFieldPaths(spec)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	cases := []struct {
		name   string
		fields string
		msg    string
		want   string
		ok     bool
	}{
		{"strings unquoted", "level,msg", `{"level":"error","msg":"boom"}`, "error boom", true},
		{"order follows the spec, not the JSON", "msg,level", `{"level":"error","msg":"boom"}`, "boom error", true},
		{"dot path", "log.level", `{"log":{"level":"warn"}}`, "warn", true},
		{"number", "count", `{"count":42}`, "42", true},
		{"float", "ratio", `{"ratio":0.5}`, "0.5", true},
		{"bool", "ok", `{"ok":true}`, "true", true},
		{"nested object as compact JSON", "ctx", `{"ctx":{"a":1,"b":"x"}}`, `{"a":1,"b":"x"}`, true},
		{"array as compact JSON", "tags", `{"tags":["a","b"]}`, `["a","b"]`, true},
		{"missing field skipped, not printed as null", "level,missing,msg", `{"level":"info","msg":"hi"}`, "info hi", true},
		{"explicit null skipped like missing", "level,gone", `{"level":"info","gone":null}`, "info", true},
		{"path through a non-object fails that field", "msg.deep", `{"msg":"flat"}`, "", false},
		{"no field resolves: keep original", "nope", `{"level":"info"}`, "", false},
		{"non-JSON message: keep original", "level", "plain text line", "", false},
		{"JSON array (not object): keep original", "level", `["not","an","object"]`, "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := extractFields(c.msg, mustPaths(c.fields))
			if ok != c.ok || got != c.want {
				t.Errorf("extractFields(%q, %q) = (%q, %v), want (%q, %v)", c.msg, c.fields, got, ok, c.want, c.ok)
			}
		})
	}
}

// fieldMapper must keep the event with its original message when nothing
// resolves — --fields must not hide off-schema lines.
func TestFieldMapperKeepsUnmappableMessages(t *testing.T) {
	paths, err := parseFieldPaths("level")
	if err != nil {
		t.Fatal(err)
	}
	m := fieldMapper(paths)

	ev := m(resolog.Event{Message: "not json"})
	if ev.Message != "not json" {
		t.Errorf("non-JSON message rewritten to %q, want unchanged", ev.Message)
	}
	ev = m(resolog.Event{Message: `{"level":"error"}`})
	if ev.Message != "error" {
		t.Errorf("mapped message = %q, want %q", ev.Message, "error")
	}
}

// eventCollector gathers events for chain tests.
type eventCollector struct{ events []resolog.Event }

func (s *eventCollector) Consume(ctx context.Context, events <-chan resolog.Event) error {
	for ev := range events {
		s.events = append(s.events, ev)
	}
	return nil
}

// TestFieldsThenGrepChainOrder checks the CLI's chain order: the --fields
// mapping runs before --grep, so grep matches the extracted view (what the
// user sees), not the raw JSON blob.
func TestFieldsThenGrepChainOrder(t *testing.T) {
	paths, err := parseFieldPaths("level,msg")
	if err != nil {
		t.Fatal(err)
	}
	grepRe := regexp.MustCompile(`^error `) // matches only the extracted form

	collector := &eventCollector{}
	var sink resolog.Sink = collector
	sink = resolog.FilterSink{Inner: sink, Keep: func(ev resolog.Event) bool { return grepRe.MatchString(ev.Message) }}
	sink = resolog.MapSink{Inner: sink, Map: fieldMapper(paths)}

	// If grep ran on the raw messages instead, every JSON line would start with
	// "{" and be dropped — kept "error boom" proves the mapping ran first.
	in := make(chan resolog.Event, 3)
	in <- resolog.Event{Message: `{"level":"error","msg":"boom"}`} // extracted "error boom": kept
	in <- resolog.Event{Message: `{"level":"info","msg":"fine"}`}  // extracted "info fine": dropped
	in <- resolog.Event{Message: "plain text line"}                // passthrough, no leading "error ": dropped
	close(in)

	if err := sink.Consume(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if len(collector.events) != 1 || collector.events[0].Message != "error boom" {
		t.Errorf("got %+v, want just the extracted %q", collector.events, "error boom")
	}
}

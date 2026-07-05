package main

import (
	"strings"
	"testing"
	"time"

	"github.com/tawAsh1/resolog"
	"github.com/tawAsh1/resolog/resolver/batch"
	"github.com/tawAsh1/resolog/resolver/batchqueue"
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

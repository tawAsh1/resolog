package livetail

import (
	"fmt"
	"testing"

	"github.com/tawAsh1/resolog"
)

// sub builds a bare subscriber for planning tests: partition and route only
// look at src, so ctx/channels stay nil.
func sub(group, stream string) *subscriber {
	return &subscriber{src: resolog.Source{
		Key:       group + "\x00" + stream,
		LogGroup:  group,
		LogStream: stream,
	}}
}

// wideSubs builds n group-wide subscribers on distinct groups g-000..g-(n-1).
func wideSubs(n int) []*subscriber {
	subs := make([]*subscriber, n)
	for i := range subs {
		subs[i] = sub(fmt.Sprintf("g-%03d", i), "")
	}
	return subs
}

// streamSubs builds n stream-specific subscribers on one group, streams
// s-000..s-(n-1).
func streamSubs(group string, n int) []*subscriber {
	subs := make([]*subscriber, n)
	for i := range subs {
		subs[i] = sub(group, fmt.Sprintf("s-%03d", i))
	}
	return subs
}

// coversEachSubOnce fails the test unless every subscriber of batch appears in
// exactly one plan. Stream blocks on its subscriber's ready channel, and only
// the plan that owns a subscriber closes it — a dropped or double-planned
// subscriber means a hang or a double-close panic.
func coversEachSubOnce(t *testing.T, batch []*subscriber, plans []sessionPlan) {
	t.Helper()
	count := map[*subscriber]int{}
	for _, p := range plans {
		for _, s := range p.subs {
			count[s]++
		}
	}
	for i, s := range batch {
		if count[s] != 1 {
			t.Errorf("batch[%d] (%s:%s) appears in %d plans, want exactly 1",
				i, s.src.LogGroup, s.src.LogStream, count[s])
		}
	}
	total := 0
	for _, n := range count {
		total += n
	}
	if total != len(batch) {
		t.Errorf("plans reference %d subscriber slots, batch has %d", total, len(batch))
	}
}

func TestPartitionEmptyBatch(t *testing.T) {
	if plans := partition(nil); len(plans) != 0 {
		t.Errorf("partition(nil) = %d plans, want 0", len(plans))
	}
}

func TestPartitionGroupWideChunking(t *testing.T) {
	cases := []struct {
		groups    int
		wantPlans int
	}{
		{1, 1},
		{MaxGroupsPerSession, 1},     // 10: exactly one full session
		{MaxGroupsPerSession + 1, 2}, // 11: one full + one single
	}
	for _, tc := range cases {
		batch := wideSubs(tc.groups)
		plans := partition(batch)
		if len(plans) != tc.wantPlans {
			t.Errorf("%d group-wide sources: %d plans, want %d", tc.groups, len(plans), tc.wantPlans)
			continue
		}
		coversEachSubOnce(t, batch, plans)
		seenGroups := 0
		for _, p := range plans {
			if len(p.groups) > MaxGroupsPerSession {
				t.Errorf("plan has %d groups, cap is %d", len(p.groups), MaxGroupsPerSession)
			}
			if len(p.streams) != 0 {
				t.Errorf("group-wide plan should have no stream narrowing, got %v", p.streams)
			}
			seenGroups += len(p.groups)
		}
		if seenGroups != tc.groups {
			t.Errorf("plans cover %d groups, want %d", seenGroups, tc.groups)
		}
	}
}

func TestPartitionStreamChunking(t *testing.T) {
	cases := []struct {
		streams   int
		wantPlans int
	}{
		{MaxStreamsPerSession - 1, 1}, // 99
		{MaxStreamsPerSession, 1},     // 100: exactly one full session
		{MaxStreamsPerSession + 1, 2}, // 101: one full + one single
	}
	for _, tc := range cases {
		batch := streamSubs("g", tc.streams)
		plans := partition(batch)
		if len(plans) != tc.wantPlans {
			t.Errorf("%d stream sources: %d plans, want %d", tc.streams, len(plans), tc.wantPlans)
			continue
		}
		coversEachSubOnce(t, batch, plans)
		seenStreams := 0
		for _, p := range plans {
			if len(p.groups) != 1 || p.groups[0] != "g" {
				t.Errorf("stream plan groups = %v, want [g]", p.groups)
			}
			if len(p.streams) == 0 || len(p.streams) > MaxStreamsPerSession {
				t.Errorf("plan has %d streams, want 1..%d", len(p.streams), MaxStreamsPerSession)
			}
			seenStreams += len(p.streams)
		}
		if seenStreams != tc.streams {
			t.Errorf("plans cover %d streams, want %d", seenStreams, tc.streams)
		}
	}
}

// A group-wide source and stream-specific sources of the same group must share
// one unfiltered session: the group is already streamed whole, so narrowing
// would only open a redundant session. route narrows for the stream sources.
func TestPartitionMixedWideAndStreamSameGroup(t *testing.T) {
	batch := []*subscriber{sub("g", ""), sub("g", "s-1"), sub("g", "s-2")}
	plans := partition(batch)
	if len(plans) != 1 {
		t.Fatalf("got %d plans, want 1 shared unfiltered session", len(plans))
	}
	p := plans[0]
	if len(p.groups) != 1 || p.groups[0] != "g" {
		t.Errorf("groups = %v, want [g]", p.groups)
	}
	if len(p.streams) != 0 {
		t.Errorf("session must be unfiltered (no LogStreamNames), got %v", p.streams)
	}
	if len(p.subs) != 3 {
		t.Errorf("all 3 subscribers should ride the one session, got %d", len(p.subs))
	}
	coversEachSubOnce(t, batch, plans)
}

// Wide and stream-only groups in one batch: the wide group is packed into a
// multi-group session, the stream-only group gets its own narrowed session.
func TestPartitionMixedGroups(t *testing.T) {
	batch := []*subscriber{
		sub("wide-a", ""),
		sub("wide-b", ""),
		sub("streams-only", "s-1"),
		sub("streams-only", "s-2"),
	}
	plans := partition(batch)
	if len(plans) != 2 {
		t.Fatalf("got %d plans, want 2 (one wide, one narrowed)", len(plans))
	}
	coversEachSubOnce(t, batch, plans)

	widePlan, streamPlan := plans[0], plans[1]
	if len(widePlan.streams) != 0 && len(streamPlan.streams) == 0 {
		widePlan, streamPlan = streamPlan, widePlan
	}
	if got, want := widePlan.groups, []string{"wide-a", "wide-b"}; !equalStrings(got, want) {
		t.Errorf("wide plan groups = %v, want %v", got, want)
	}
	if len(streamPlan.groups) != 1 || streamPlan.groups[0] != "streams-only" {
		t.Errorf("stream plan groups = %v, want [streams-only]", streamPlan.groups)
	}
	if got, want := streamPlan.streams, []string{"s-1", "s-2"}; !equalStrings(got, want) {
		t.Errorf("stream plan streams = %v, want %v", got, want)
	}
}

// Two subscribers naming the same group+stream are distinct subscriptions:
// one LogStreamNames entry, both subscribers attached.
func TestPartitionDuplicateStreamSubscribers(t *testing.T) {
	batch := []*subscriber{sub("g", "s"), sub("g", "s")}
	plans := partition(batch)
	if len(plans) != 1 {
		t.Fatalf("got %d plans, want 1", len(plans))
	}
	if got, want := plans[0].streams, []string{"s"}; !equalStrings(got, want) {
		t.Errorf("streams = %v, want %v (deduplicated)", got, want)
	}
	if len(plans[0].subs) != 2 {
		t.Errorf("both subscribers must attach, got %d", len(plans[0].subs))
	}
	coversEachSubOnce(t, batch, plans)
}

// partition must be deterministic regardless of registration order, so tests
// (and debugging) can rely on exact plans.
func TestPartitionDeterministicOrder(t *testing.T) {
	forward := []*subscriber{sub("a", ""), sub("b", ""), sub("c", "s-2"), sub("c", "s-1")}
	reversed := []*subscriber{sub("c", "s-1"), sub("c", "s-2"), sub("b", ""), sub("a", "")}

	pf, pr := partition(forward), partition(reversed)
	if len(pf) != len(pr) {
		t.Fatalf("plan counts differ: %d vs %d", len(pf), len(pr))
	}
	for i := range pf {
		if !equalStrings(pf[i].groups, pr[i].groups) {
			t.Errorf("plan %d groups differ: %v vs %v", i, pf[i].groups, pr[i].groups)
		}
		if !equalStrings(pf[i].streams, pr[i].streams) {
			t.Errorf("plan %d streams differ: %v vs %v", i, pf[i].streams, pr[i].streams)
		}
	}
}

func TestRouteGroupWideMatchesAnyStream(t *testing.T) {
	s := sub("g", "")
	if got := route([]*subscriber{s}, "g", "whatever"); len(got) != 1 || got[0] != s {
		t.Errorf("group-wide subscriber should match any stream of its group, got %v", got)
	}
	if got := route([]*subscriber{s}, "other", "whatever"); len(got) != 0 {
		t.Errorf("group-wide subscriber must not match another group, got %d", len(got))
	}
}

func TestRouteStreamSpecificNeedsBothToMatch(t *testing.T) {
	s := sub("g", "s-1")
	if got := route([]*subscriber{s}, "g", "s-1"); len(got) != 1 {
		t.Errorf("exact group+stream should match, got %d", len(got))
	}
	if got := route([]*subscriber{s}, "g", "s-2"); len(got) != 0 {
		t.Errorf("wrong stream must not match, got %d", len(got))
	}
	if got := route([]*subscriber{s}, "h", "s-1"); len(got) != 0 {
		t.Errorf("wrong group must not match, got %d", len(got))
	}
}

// The both-subscribers case: a group-wide subscriber and a stream-specific one
// on the same group both receive an event from that stream. Each Source is an
// independent subscription, so this is fan-out, not duplication.
func TestRouteFansOutToWideAndStreamSubscriber(t *testing.T) {
	wide, narrow := sub("g", ""), sub("g", "s-1")
	got := route([]*subscriber{wide, narrow, sub("g", "s-2")}, "g", "s-1")
	if len(got) != 2 {
		t.Fatalf("got %d subscribers, want 2 (wide + matching stream)", len(got))
	}
	seen := map[*subscriber]bool{got[0]: true, got[1]: true}
	if !seen[wide] || !seen[narrow] {
		t.Error("expected exactly the group-wide and the matching stream subscriber")
	}
}

func TestGroupNameOf(t *testing.T) {
	cases := map[string]string{
		"arn:aws:logs:us-east-1:111:log-group:/aws/lambda/fn":   "/aws/lambda/fn",
		"arn:aws:logs:us-east-1:111:log-group:/aws/lambda/fn:*": "/aws/lambda/fn",
		"arn:aws-cn:logs:cn-north-1:111:log-group:plain":        "plain",
		"/aws/batch/job": "/aws/batch/job",
		"bare-name":      "bare-name",
	}
	for in, want := range cases {
		if got := groupNameOf(in); got != want {
			t.Errorf("groupNameOf(%q) = %q, want %q", in, got, want)
		}
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

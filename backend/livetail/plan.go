package livetail

// This file is the pure planning half of session batching: partition decides
// how a batch of registered sources maps onto StartLiveTail sessions, and
// route decides which subscribers each incoming event belongs to. It is kept
// free of SDK event-stream types deliberately — the SDK's event-stream reader
// has unexported fields and cannot be constructed outside the SDK, so the
// network-touching shell in livetail.go stays thin and everything that can be
// subtly wrong lives here, where it is unit-tested exhaustively.

import (
	"context"
	"sort"
	"strings"

	"github.com/tawAsh1/resolog"
)

// MaxStreamsPerSession is the StartLiveTail per-session cap on LogStreamNames.
// Stream-specific sources of one group beyond this are paged across additional
// sessions on the same group.
const MaxStreamsPerSession = 100

// subscriber is one Stream registration: the Source, the channel its events
// are delivered on, and the signal Stream blocks on until the batcher has
// opened (or failed to open) the session that covers it.
type subscriber struct {
	// ctx is the Stream caller's context. Sends to ch select against it so a
	// consumer that is gone can never wedge a shared session's relay.
	ctx context.Context
	src resolog.Source
	ch  chan resolog.Event

	// ready is closed once the session-open attempt for this subscriber has
	// resolved; err (read only after ready closes) carries the failure, if any.
	ready chan struct{}
	err   error
}

// sessionPlan describes one StartLiveTail session: which log groups (and, for
// a single-group session, which streams) it covers, and the subscribers its
// events are routed to.
type sessionPlan struct {
	// groups are bare log-group names; ARNs are formed at open time.
	groups []string
	// streams, when non-empty, narrows the session to these stream names.
	// Only set for single-group sessions built from stream-specific sources.
	streams []string
	// subs are the subscribers this session serves. One event may be routed
	// to several of them (see route).
	subs []*subscriber
}

// partition maps a batch of subscribers onto sessions, respecting the
// per-session caps:
//
//   - Groups with at least one group-wide subscriber (LogStream == "") are
//     tailed unfiltered, packed up to MaxGroupsPerSession groups per session.
//     Stream-specific subscribers of such a group ride the same unfiltered
//     session — route narrows for them — rather than paying for a second,
//     redundant session on a group that is already streamed whole.
//   - Groups with only stream-specific subscribers get their own session(s),
//     narrowed by LogStreamNames, up to MaxStreamsPerSession distinct streams
//     at a time.
//
// Every subscriber in the batch lands in exactly one plan. The result is
// deterministic (groups and streams sorted) so tests can assert exact plans.
func partition(batch []*subscriber) []sessionPlan {
	byGroup := map[string][]*subscriber{}
	wide := map[string]bool{}
	for _, s := range batch {
		byGroup[s.src.LogGroup] = append(byGroup[s.src.LogGroup], s)
		if s.src.LogStream == "" {
			wide[s.src.LogGroup] = true
		}
	}

	var wideGroups, streamGroups []string
	for g := range byGroup {
		if wide[g] {
			wideGroups = append(wideGroups, g)
		} else {
			streamGroups = append(streamGroups, g)
		}
	}
	sort.Strings(wideGroups)
	sort.Strings(streamGroups)

	var plans []sessionPlan
	for start := 0; start < len(wideGroups); start += MaxGroupsPerSession {
		chunk := wideGroups[start:min(start+MaxGroupsPerSession, len(wideGroups))]
		var subs []*subscriber
		for _, g := range chunk {
			subs = append(subs, byGroup[g]...)
		}
		plans = append(plans, sessionPlan{groups: chunk, subs: subs})
	}

	for _, g := range streamGroups {
		// Chunk by distinct stream name, keeping every subscriber of a stream
		// with its chunk (two sources may legitimately name the same stream).
		byStream := map[string][]*subscriber{}
		for _, s := range byGroup[g] {
			byStream[s.src.LogStream] = append(byStream[s.src.LogStream], s)
		}
		streams := make([]string, 0, len(byStream))
		for st := range byStream {
			streams = append(streams, st)
		}
		sort.Strings(streams)
		for start := 0; start < len(streams); start += MaxStreamsPerSession {
			chunk := streams[start:min(start+MaxStreamsPerSession, len(streams))]
			var subs []*subscriber
			for _, st := range chunk {
				subs = append(subs, byStream[st]...)
			}
			plans = append(plans, sessionPlan{groups: []string{g}, streams: chunk, subs: subs})
		}
	}
	return plans
}

// route returns the subscribers among subs that an event from group/stream
// belongs to: a group-wide subscriber matches on group alone, a
// stream-specific one needs group and stream to match. A group-wide and a
// stream-specific subscriber can both cover the same event, so one line may
// fan out to several subscribers — each Source is an independent
// subscription, so that is correct, not a duplicate.
func route(subs []*subscriber, group, stream string) []*subscriber {
	var matched []*subscriber
	for _, s := range subs {
		if s.src.LogGroup != group {
			continue
		}
		if s.src.LogStream == "" || s.src.LogStream == stream {
			matched = append(matched, s)
		}
	}
	return matched
}

// groupNameOf normalizes a Live Tail event's LogGroupIdentifier — the service
// reports the ARN form StartLiveTail was given — back to the bare group name a
// Source carries. Bare names pass through untouched, and a defensive ":*"
// suffix is stripped (StartLiveTail ARNs must not carry it, but the ARN form
// with it is common enough elsewhere to be lenient about).
func groupNameOf(identifier string) string {
	if i := strings.LastIndex(identifier, ":log-group:"); i >= 0 {
		identifier = identifier[i+len(":log-group:"):]
	}
	return strings.TrimSuffix(identifier, ":*")
}

// Package livetail is the real-time Backend, built on CloudWatch Logs
// StartLiveTail.
//
// AWS caps concurrent Live Tail sessions per account (the cap is small), while
// a single session can cover up to MaxGroupsPerSession log groups, or one
// group narrowed to up to MaxStreamsPerSession streams. Opening one session
// per Source would exhaust the cap the moment a resolver fans out (an
// sfn-execution discovering thirty Lambdas), so this backend batches: Stream
// registers each source, registrations that arrive within a short coalescing
// window are partitioned into shared sessions, and a demux routes each
// incoming event to every registered source it belongs to. Partitioning and
// routing are pure functions in plan.go — the SDK's event-stream reader cannot
// be constructed outside the SDK, so the network shell here stays thin and the
// logic stays unit-tested.
package livetail

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cwl "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs"
	cwltypes "github.com/aws/aws-sdk-go-v2/service/cloudwatchlogs/types"

	"github.com/tawAsh1/resolog"
)

// MaxGroupsPerSession is the StartLiveTail per-session log-group cap; partition
// packs group-wide sources into sessions of at most this many groups.
//
// TODO: confirm against the current service limit before relying on it.
const MaxGroupsPerSession = 10

// coalesceWindow is how long the batcher waits after a batch's first
// registration before opening sessions. Resolvers discover sources in bursts —
// one history sweep of a Step Functions execution can surface dozens — and
// Tail opens a stream per source as each is discovered, so waiting a beat lets
// a burst land in few sessions instead of one session per source. The window
// runs from the batch's first registration (not rolling), so a steady trickle
// cannot defer the flush forever; late discoveries simply form the next batch.
const coalesceWindow = 250 * time.Millisecond

// API is the slice of the CloudWatch Logs client this backend needs, declared
// locally so the dependency is explicit. The real *cloudwatchlogs.Client
// satisfies it. (The returned event stream is a concrete SDK type, so this
// backend is exercised end-to-end rather than via a fake; the pure planning
// logic is unit-tested separately.)
type API interface {
	StartLiveTail(ctx context.Context, in *cwl.StartLiveTailInput, optFns ...func(*cwl.Options)) (*cwl.StartLiveTailOutput, error)
}

// Backend tails sources live via StartLiveTail, batching sources into shared
// sessions (see the package comment).
type Backend struct {
	api    API
	region string
	// account is the AWS account id that owns the log groups. region and account
	// are needed because StartLiveTail identifies log groups by ARN, but a Source
	// carries only the group name; see arnFor.
	account       string
	filterPattern string

	// notify, if set, receives one-line, human-facing notices (session drop,
	// reopen) — see WithNotify. Never written to stdout: that's the log stream.
	notify func(string)

	// window is the coalescing window; coalesceWindow in production, shortened
	// by tests.
	window time.Duration

	// reopenDelay computes the backoff before a reopen attempt; nextDelay in
	// production, shortened by tests so the retry loop doesn't need real
	// seconds to exercise.
	reopenDelay func(attempt int) time.Duration

	mu      sync.Mutex
	pending []*subscriber
	// flushArmed reports whether the current batch's flush timer is running.
	flushArmed bool
}

// Option configures a live Backend.
type Option func(*Backend)

// WithFilterPattern sets a CloudWatch Logs filter pattern applied server-side:
// it is passed as LogEventFilterPattern on every StartLiveTail session this
// backend opens, so only matching events are streamed down. Empty (the
// default) means no filter.
func WithFilterPattern(p string) Option {
	return func(b *Backend) { b.filterPattern = p }
}

// WithNotify registers f to receive one-line, human-facing notices about
// session lifecycle events this backend can't otherwise surface: a session
// dying unexpectedly and a successful reopen (see relay). Without it (the
// default) these events are silent — the backend has no error/notice channel
// today, and stdout is the log stream itself, so a caller that wants
// visibility must opt in and route f somewhere other than stdout (the CLI
// wires it to stderr).
func WithNotify(f func(msg string)) Option {
	return func(b *Backend) { b.notify = f }
}

// notifyf calls b.notify if one is registered; a no-op otherwise.
func (b *Backend) notifyf(msg string) {
	if b.notify != nil {
		b.notify(msg)
	}
}

// New builds a live Backend from a CloudWatch Logs client. region and account
// (the AWS region and account id that own the log groups) are required: a Source
// names its log group, but StartLiveTail identifies log groups by ARN, so the
// backend rebuilds the ARN from these.
func New(api API, region, account string, opts ...Option) *Backend {
	b := &Backend{api: api, region: region, account: account, window: coalesceWindow, reopenDelay: nextDelay}
	for _, fn := range opts {
		fn(b)
	}
	return b
}

// arnFor builds the log-group ARN StartLiveTail wants from a bare group name.
// The ARN must not end with ":*" (the StartLiveTail form), so this appends none.
func (b *Backend) arnFor(group string) (string, error) {
	if b.region == "" || b.account == "" {
		return "", fmt.Errorf("livetail: need AWS region and account to form a log-group ARN (have region=%q account=%q)", b.region, b.account)
	}
	return "arn:" + partitionForRegion(b.region) + ":logs:" + b.region + ":" + b.account + ":log-group:" + group, nil
}

// partitionForRegion maps a region to its ARN partition. The common commercial
// partition is "aws"; China and GovCloud have their own.
func partitionForRegion(region string) string {
	switch {
	case strings.HasPrefix(region, "cn-"):
		return "aws-cn"
	case strings.HasPrefix(region, "us-gov-"):
		return "aws-us-gov"
	default:
		return "aws"
	}
}

// Stream implements resolog.Backend. It registers src with the batcher and
// blocks until the shared session covering it has opened (at most the
// coalescing window plus one StartLiveTail round-trip) — Tail runs each
// source's Stream call on its own goroutine, so blocking here serializes
// nothing, and it keeps session-open failures on Stream's synchronous error
// path where Tail's error handler can report them.
func (b *Backend) Stream(ctx context.Context, src resolog.Source) (<-chan resolog.Event, error) {
	if _, err := b.arnFor(src.LogGroup); err != nil {
		return nil, err // fail fast rather than poisoning a whole batch
	}
	sub := &subscriber{ctx: ctx, src: src, ch: make(chan resolog.Event), ready: make(chan struct{})}
	b.enqueue(ctx, sub)
	select {
	case <-sub.ready:
		if sub.err != nil {
			return nil, sub.err
		}
		return sub.ch, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// enqueue adds sub to the pending batch, arming the flush timer if this is the
// batch's first registration.
func (b *Backend) enqueue(ctx context.Context, sub *subscriber) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pending = append(b.pending, sub)
	if !b.flushArmed {
		b.flushArmed = true
		// The batch flushes with its first registrant's context. Every Stream
		// call of a run shares Tail's context in practice, so this IS the
		// shared context; sends to an individual subscriber still guard that
		// subscriber's own context (see relay).
		time.AfterFunc(b.window, func() { b.flush(ctx) })
	}
}

// flush takes the pending batch, partitions it into session plans, and opens
// each session. Opens are synchronous so that every Stream call waiting on
// this batch returns only after its own session attempt has resolved; the
// per-session relays then run on their own goroutines.
func (b *Backend) flush(ctx context.Context) {
	b.mu.Lock()
	batch := b.pending
	b.pending = nil
	b.flushArmed = false
	b.mu.Unlock()
	for _, plan := range partition(batch) {
		b.openSession(ctx, plan)
	}
}

// openSession starts one Live Tail session for plan. On failure every
// subscriber in the plan fails — they asked to share this session, and there
// is no per-source fallback to open more sessions with (that would be the
// exact session-per-source pattern batching exists to avoid). On success the
// relay goroutine takes over and the subscribers' Stream calls return.
func (b *Backend) openSession(ctx context.Context, plan sessionPlan) {
	in, err := b.sessionInput(plan)
	if err == nil {
		var out *cwl.StartLiveTailOutput
		out, err = b.api.StartLiveTail(ctx, in)
		if err == nil {
			for _, s := range plan.subs {
				close(s.ready)
			}
			go b.relay(ctx, in, out, plan.subs)
			return
		}
	}
	err = wrapSessionErr(err)
	for _, s := range plan.subs {
		s.err = err
		close(s.ready)
	}
}

// sessionInput builds the StartLiveTailInput for a plan: its groups as ARNs,
// its stream narrowing if any, and the backend-wide filter pattern.
func (b *Backend) sessionInput(plan sessionPlan) (*cwl.StartLiveTailInput, error) {
	arns := make([]string, len(plan.groups))
	for i, g := range plan.groups {
		arn, err := b.arnFor(g)
		if err != nil {
			return nil, err
		}
		arns[i] = arn
	}
	in := &cwl.StartLiveTailInput{LogGroupIdentifiers: arns}
	if len(plan.streams) > 0 {
		in.LogStreamNames = plan.streams
	}
	if b.filterPattern != "" {
		in.LogEventFilterPattern = aws.String(b.filterPattern)
	}
	return in, nil
}

// wrapSessionErr adds actionable guidance to the failure batching makes more
// likely: the per-account cap on concurrent Live Tail sessions is small, so
// LimitExceededException is the expected way StartLiveTail says no when other
// sessions (this run's earlier batches, or another tool's) hold the slots.
func wrapSessionErr(err error) error {
	var limit *cwltypes.LimitExceededException
	if errors.As(err, &limit) {
		return fmt.Errorf("live tail session limit reached; try --backend poll, or narrow the resource to fewer log groups: %w", err)
	}
	return err
}

// relay pumps one session's event stream into its subscribers until ctx is
// cancelled, then closes every subscriber's channel. It is the outer loop
// around pumpSession: each call to pumpSession serves one StartLiveTail
// session end-to-end, and relay reopens a new session (same in, the request
// that opened the one that just ended) whenever a session ends on its own
// rather than via ctx cancellation.
//
// Sessions live until ctx cancellation: Tail cancels the shared context when a
// run ends, which is when live sessions stop mattering. A session whose
// subscribers have all individually gone away keeps its slot until then —
// per-subscriber teardown isn't tracked, a simplicity-for-slot-usage tradeoff
// that only costs anything when a caller cancels sources one by one, which
// Tail doesn't.
//
// A session can end on its own two ways: the network drops (or the service
// evicts it) early, or StartLiveTail's own hard cap — sessions are capped at
// roughly three hours server-side — closes it right on schedule. Either way
// looks the same here (stream.Events() closing without ctx being done), and
// either way relay treats it as reopenable: it retries StartLiveTail with the
// same input, backing off between attempts (see nextDelay), until either a
// new session opens or ctx is cancelled. Events emitted between the old
// session dying and the new one opening are lost — Live Tail is a best-effort
// real-time stream, not a durable log, so there is nothing to replay from.
func (b *Backend) relay(ctx context.Context, in *cwl.StartLiveTailInput, out *cwl.StartLiveTailOutput, subs []*subscriber) {
	defer func() {
		for _, s := range subs {
			close(s.ch)
		}
	}()

	for {
		pumpSession(ctx, out, subs)
		if ctxErr := ctx.Err(); !shouldReopen(ctxErr) {
			return
		}
		b.notifyf("live tail session ended; reconnecting... (events during the gap are not replayed)")
		var err error
		out, err = b.reopen(ctx, in)
		if err != nil {
			// Only ctx cancellation gives up on reopening (see reopen); any
			// other outcome means ctx died mid-retry, so relaying is over.
			return
		}
		b.notifyf("reconnected")
	}
}

// reopen retries StartLiveTail with in, backing off between attempts, until a
// session opens or ctx is cancelled. It retries every failure — including the
// session-limit error, since another session (this backend's or another
// tool's) may free a slot — the backoff cap is what keeps that from
// tightening into a hot loop. All waiting selects on ctx.Done so a cancelled
// run exits promptly with no leaked timer.
func (b *Backend) reopen(ctx context.Context, in *cwl.StartLiveTailInput) (*cwl.StartLiveTailOutput, error) {
	for attempt := 1; ; attempt++ {
		out, err := b.api.StartLiveTail(ctx, in)
		if err == nil {
			return out, nil
		}
		if waitErr := waitForRetry(ctx, b.reopenDelay(attempt)); waitErr != nil {
			return nil, waitErr
		}
	}
}

// pumpSession relays one session's events to subs until ctx is cancelled or
// the stream ends on its own (network drop, server-side eviction, or the
// session's hard cap being reached). It does not decide whether to reopen —
// that is relay's job — so it never closes a subscriber channel itself.
func pumpSession(ctx context.Context, out *cwl.StartLiveTailOutput, subs []*subscriber) {
	stream := out.GetStream()
	defer stream.Close()

	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-stream.Events():
			if !ok {
				return // session ended; stream.Err() carries any cause
			}
			upd, isUpdate := msg.(*cwltypes.StartLiveTailResponseStreamMemberSessionUpdate)
			if !isUpdate {
				continue // SessionStart and any other frames carry no log lines
			}
			for i := range upd.Value.SessionResults {
				e := upd.Value.SessionResults[i]
				group := groupNameOf(aws.ToString(e.LogGroupIdentifier))
				for _, s := range route(subs, group, aws.ToString(e.LogStreamName)) {
					select {
					case s.ch <- convert(s.src, e):
					case <-s.ctx.Done():
						// this subscriber's consumer is gone; drop its copy
					case <-ctx.Done():
						return
					}
				}
			}
		}
	}
}

// convert turns a Live Tail log event into a resolog.Event. For a group-wide
// source the per-event stream name is folded into the label and key so the
// renderer's gutter still distinguishes streams.
func convert(src resolog.Source, e cwltypes.LiveTailSessionLogEvent) resolog.Event {
	if src.LogStream == "" {
		if s := aws.ToString(e.LogStreamName); s != "" {
			src.Label = src.Label + " " + s
			src.Key = src.LogGroup + "\x00" + s
		}
	}
	return resolog.Event{
		Source:    src,
		Timestamp: time.UnixMilli(aws.ToInt64(e.Timestamp)),
		Ingestion: time.UnixMilli(aws.ToInt64(e.IngestionTime)),
		Message:   aws.ToString(e.Message),
	}
}

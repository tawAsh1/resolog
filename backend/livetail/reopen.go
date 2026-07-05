package livetail

// This file is the pure decision logic behind session reopening: whether a
// dead session should be reopened at all (shouldReopen) and how long to wait
// before the next reopen attempt (nextDelay). Both are free of SDK and network
// types so they can be table-tested directly; the network-touching retry loop
// lives in relay (livetail.go).

import (
	"context"
	"math/rand"
	"time"
)

// reopenBaseDelay is the first retry's backoff (before jitter).
const reopenBaseDelay = 1 * time.Second

// reopenMaxDelay caps the backoff: retries keep happening (a session limit
// error may clear as other sessions end), but never slower than this.
const reopenMaxDelay = 30 * time.Second

// shouldReopen decides, after a session's event stream ends, whether relay
// should attempt to reopen it. ctxErr is ctx.Err() at the moment the stream
// ended; a non-nil value means the caller is shutting down, which always wins
// over reopening regardless of why the stream itself ended.
func shouldReopen(ctxErr error) bool {
	return ctxErr == nil
}

// nextDelay returns the backoff before reopen attempt number attempt (1 for
// the first retry, 2 for the second, ...). It doubles the base delay per
// attempt up to reopenMaxDelay, then adds up to 50% jitter so many resolog
// processes hitting the same account-wide session limit don't retry in
// lockstep. attempt <= 0 is treated as 1.
func nextDelay(attempt int) time.Duration {
	if attempt <= 0 {
		attempt = 1
	}
	d := reopenBaseDelay
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= reopenMaxDelay {
			d = reopenMaxDelay
			break
		}
	}
	// Jitter: d .. 1.5*d, capped at reopenMaxDelay.
	jitter := time.Duration(rand.Int63n(int64(d) / 2))
	d += jitter
	if d > reopenMaxDelay {
		d = reopenMaxDelay
	}
	return d
}

// waitForRetry blocks for d, or returns ctx.Err() early if ctx is cancelled
// first. It always stops its timer, so a cancelled wait leaks nothing.
func waitForRetry(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

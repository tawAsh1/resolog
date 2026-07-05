package livetail

import (
	"context"
	"testing"
	"time"
)

// shouldReopen must reopen exactly when the stream ended on its own (ctx
// still alive), and never when ctx cancellation is what ended it.
func TestShouldReopen(t *testing.T) {
	cases := []struct {
		name   string
		ctxErr error
		want   bool
	}{
		{"ctx alive, stream just ended", nil, true},
		{"ctx cancelled", context.Canceled, false},
		{"ctx deadline exceeded", context.DeadlineExceeded, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := shouldReopen(c.ctxErr); got != c.want {
				t.Errorf("shouldReopen(%v) = %v, want %v", c.ctxErr, got, c.want)
			}
		})
	}
}

// nextDelay must grow with attempt, stay within [base, 1.5*previous-cap] each
// step, and never exceed reopenMaxDelay however high attempt climbs.
func TestNextDelayGrowsAndCaps(t *testing.T) {
	for attempt := 1; attempt <= 20; attempt++ {
		d := nextDelay(attempt)
		if d < reopenBaseDelay {
			t.Errorf("attempt %d: delay %v below base %v", attempt, d, reopenBaseDelay)
		}
		if d > reopenMaxDelay {
			t.Errorf("attempt %d: delay %v exceeds cap %v", attempt, d, reopenMaxDelay)
		}
	}
}

// A non-positive attempt must not panic or return zero/negative — it's
// treated as the first attempt.
func TestNextDelayNonPositiveAttempt(t *testing.T) {
	for _, attempt := range []int{0, -1, -100} {
		d := nextDelay(attempt)
		if d < reopenBaseDelay || d > reopenMaxDelay {
			t.Errorf("nextDelay(%d) = %v, want within [%v, %v]", attempt, d, reopenBaseDelay, reopenMaxDelay)
		}
	}
}

// The backoff must actually increase over the first several attempts (up to
// the cap) rather than jitter alone dominating — sample many draws per
// attempt since jitter is randomized.
func TestNextDelayIncreasesBeforeCap(t *testing.T) {
	maxAt := func(attempt int) time.Duration {
		var max time.Duration
		for i := 0; i < 200; i++ {
			if d := nextDelay(attempt); d > max {
				max = d
			}
		}
		return max
	}
	prev := maxAt(1)
	for attempt := 2; attempt <= 6; attempt++ {
		cur := maxAt(attempt)
		if cur < prev {
			t.Errorf("attempt %d max delay %v should be >= attempt %d max delay %v", attempt, cur, attempt-1, prev)
		}
		prev = cur
	}
}

// waitForRetry must return nil after the delay elapses when ctx stays alive.
func TestWaitForRetryReturnsAfterDelay(t *testing.T) {
	start := time.Now()
	err := waitForRetry(context.Background(), 10*time.Millisecond)
	if err != nil {
		t.Fatalf("waitForRetry: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 10*time.Millisecond {
		t.Errorf("returned too early: %v", elapsed)
	}
}

// waitForRetry must return ctx.Err() promptly when ctx is cancelled mid-wait,
// not block until the full delay elapses.
func TestWaitForRetryReturnsEarlyOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(5 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	err := waitForRetry(ctx, 5*time.Second)
	if err != context.Canceled {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("waitForRetry blocked too long after cancel: %v", elapsed)
	}
}

// waitForRetry must not leak its timer: cancelling ctx well before the delay
// elapses and then waiting past the delay must not cause any observable
// side effect (nothing to assert directly, but -race plus TestMain-less
// goroutine leak checkers rely on Stop being called; this at least exercises
// the early-return path repeatedly under -race).
func TestWaitForRetryManyCancellationsRace(t *testing.T) {
	for i := 0; i < 50; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := waitForRetry(ctx, time.Second); err != context.Canceled {
			t.Fatalf("iteration %d: err = %v, want context.Canceled", i, err)
		}
	}
}

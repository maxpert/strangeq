package management

import (
	"strconv"
	"testing"
	"time"
)

// TestLockout_RetryAfterRoundsUpAndIsAtLeastOne checks the sub-second tail of a window.
func TestLockout_RetryAfterRoundsUpAndIsAtLeastOne(t *testing.T) {
	now := time.Now()
	c := newCounterWindow(10*time.Second, 1, func() time.Time { return now })
	c.allow("k")
	now = now.Add(9400 * time.Millisecond)
	if got := c.retryAfterSeconds("k"); got != 1 {
		t.Fatalf("0.6s left: Retry-After = %d, want 1", got)
	}
	now = now.Add(-9400*time.Millisecond + 2500*time.Millisecond)
	if got := c.retryAfterSeconds("k"); got != 8 {
		t.Fatalf("7.5s left: Retry-After = %d, want 8", got)
	}
	if got := c.retryAfterSeconds("unseen"); got != 1 {
		t.Fatalf("a key with no window: Retry-After = %d, want 1", got)
	}
}

// TestCounterWindow_ForgetsExpiredKeys checks that idle keys do not accumulate.
func TestCounterWindow_ForgetsExpiredKeys(t *testing.T) {
	now := time.Now()
	c := newCounterWindow(time.Minute, 5, func() time.Time { return now })
	for i := 0; i < 100; i++ {
		c.allow("k" + strconv.Itoa(i))
	}
	now = now.Add(2 * time.Minute)
	c.allow("fresh")
	c.mu.Lock()
	n := len(c.entries)
	c.mu.Unlock()
	if n != 1 {
		t.Fatalf("entries after expiry = %d, want 1", n)
	}
}

package limiter

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// fakeClock is a controllable clock for deterministic tests.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTestRedis(t *testing.T) (*redis.Client, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb, mr
}

func TestTokenBucket_AllowsBurstThenBlocks(t *testing.T) {
	ctx := context.Background()
	rdb, _ := newTestRedis(t)
	clk := &fakeClock{now: time.Unix(1_700_000_000, 0)}

	// capacity 5, refill 1 token/sec.
	tb, err := NewTokenBucket(ctx, rdb, "test", 5, 1.0, clk)
	if err != nil {
		t.Fatalf("new token bucket: %v", err)
	}

	// First 5 requests should be allowed (full bucket), 6th blocked.
	for i := 0; i < 5; i++ {
		res, err := tb.Allow(ctx, "user1")
		if err != nil {
			t.Fatalf("allow %d: %v", i, err)
		}
		if !res.Allowed {
			t.Fatalf("request %d should be allowed (burst within capacity)", i)
		}
	}
	res, _ := tb.Allow(ctx, "user1")
	if res.Allowed {
		t.Fatal("6th request should be blocked: bucket empty")
	}
	if res.RetryAfter <= 0 {
		t.Fatal("blocked request should report a positive RetryAfter")
	}
}

func TestTokenBucket_RefillsOverTime(t *testing.T) {
	ctx := context.Background()
	rdb, _ := newTestRedis(t)
	clk := &fakeClock{now: time.Unix(1_700_000_000, 0)}

	tb, err := NewTokenBucket(ctx, rdb, "test", 5, 2.0, clk) // 2 tokens/sec
	if err != nil {
		t.Fatalf("new token bucket: %v", err)
	}
	// Drain the bucket.
	for i := 0; i < 5; i++ {
		if r, _ := tb.Allow(ctx, "u"); !r.Allowed {
			t.Fatalf("drain %d unexpectedly blocked", i)
		}
	}
	if r, _ := tb.Allow(ctx, "u"); r.Allowed {
		t.Fatal("should be empty")
	}
	// Advance 1 second -> 2 tokens refilled.
	clk.Advance(1 * time.Second)
	for i := 0; i < 2; i++ {
		if r, _ := tb.Allow(ctx, "u"); !r.Allowed {
			t.Fatalf("after refill, request %d should be allowed", i)
		}
	}
	if r, _ := tb.Allow(ctx, "u"); r.Allowed {
		t.Fatal("only 2 tokens should have refilled in 1s at 2 tokens/sec")
	}
}

func TestTokenBucket_PerKeyIsolation(t *testing.T) {
	ctx := context.Background()
	rdb, _ := newTestRedis(t)
	clk := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	tb, _ := NewTokenBucket(ctx, rdb, "test", 2, 1.0, clk)

	// Exhaust user A.
	tb.Allow(ctx, "A")
	tb.Allow(ctx, "A")
	if r, _ := tb.Allow(ctx, "A"); r.Allowed {
		t.Fatal("user A should be exhausted")
	}
	// User B is unaffected.
	if r, _ := tb.Allow(ctx, "B"); !r.Allowed {
		t.Fatal("user B should have a full bucket")
	}
}

func TestSlidingWindow_EnforcesLimit(t *testing.T) {
	ctx := context.Background()
	rdb, _ := newTestRedis(t)
	clk := &fakeClock{now: time.Unix(1_700_000_000, 0)}

	sw, err := NewSlidingWindow(ctx, rdb, "test", time.Second, 3, clk)
	if err != nil {
		t.Fatalf("new sliding window: %v", err)
	}
	for i := 0; i < 3; i++ {
		if r, _ := sw.Allow(ctx, "u"); !r.Allowed {
			t.Fatalf("request %d within limit should be allowed", i)
		}
	}
	if r, _ := sw.Allow(ctx, "u"); r.Allowed {
		t.Fatal("4th request in window should be blocked")
	}
}

func TestSlidingWindow_BoundaryRollsOff(t *testing.T) {
	ctx := context.Background()
	rdb, mr := newTestRedis(t)
	clk := &fakeClock{now: time.Unix(1_700_000_000, 0)}

	sw, _ := NewSlidingWindow(ctx, rdb, "test", time.Second, 2, clk)
	// Two at t=0.
	sw.Allow(ctx, "u")
	sw.Allow(ctx, "u")
	if r, _ := sw.Allow(ctx, "u"); r.Allowed {
		t.Fatal("3rd request at t=0 should be blocked")
	}
	// Advance just past the window so the first two roll off.
	clk.Advance(1100 * time.Millisecond)
	mr.FastForward(1100 * time.Millisecond) // age miniredis TTLs too
	if r, _ := sw.Allow(ctx, "u"); !r.Allowed {
		t.Fatal("after window slides, request should be allowed again")
	}
}

func TestSlidingWindow_ConcurrentAtomicity(t *testing.T) {
	ctx := context.Background()
	rdb, _ := newTestRedis(t)
	clk := &fakeClock{now: time.Unix(1_700_000_000, 0)}

	const limit = 50
	sw, _ := NewSlidingWindow(ctx, rdb, "test", time.Second, limit, clk)

	// Fire 200 concurrent requests; exactly `limit` must be allowed.
	var (
		allowed int64
		mu      sync.Mutex
		wg      sync.WaitGroup
	)
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r, err := sw.Allow(ctx, "shared"); err == nil && r.Allowed {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if allowed != limit {
		t.Fatalf("expected exactly %d allowed under concurrency, got %d", limit, allowed)
	}
}

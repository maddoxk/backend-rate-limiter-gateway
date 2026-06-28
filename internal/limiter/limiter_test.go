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

// storeFactory builds a fresh store plus an optional time-advance hook. For the
// memory store the hook drives a fake clock; for Redis it fast-forwards
// miniredis. Returning a hook keeps the algorithm tests backend-agnostic.
type storeFactory struct {
	name    string
	clock   *fakeClock // nil for stores that ignore wall clock control
	make    func(t *testing.T) Store
	advance func(d time.Duration)
}

// stores returns one factory per backend so every algorithm test runs against
// both the in-memory and Redis implementations.
func stores() []func(t *testing.T) *storeFactory {
	return []func(t *testing.T) *storeFactory{
		func(t *testing.T) *storeFactory {
			clk := &fakeClock{now: time.Unix(1_700_000_000, 0)}
			st := NewMemoryStore(WithClock(clk), WithShards(8))
			t.Cleanup(func() { _ = st.Close() })
			return &storeFactory{
				name:    "memory",
				clock:   clk,
				make:    func(*testing.T) Store { return st },
				advance: func(d time.Duration) { clk.Advance(d) },
			}
		},
		func(t *testing.T) *storeFactory {
			mr, err := miniredis.Run()
			if err != nil {
				t.Fatalf("miniredis: %v", err)
			}
			t.Cleanup(mr.Close)
			rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
			st, err := NewRedisStore(context.Background(), rdb)
			if err != nil {
				t.Fatalf("redis store: %v", err)
			}
			t.Cleanup(func() { _ = st.Close() })
			return &storeFactory{
				name:    "redis",
				make:    func(*testing.T) Store { return st },
				advance: func(d time.Duration) { mr.FastForward(d) },
			}
		},
	}
}

func newTB(t *testing.T, store Store, capacity int64, rate float64) Limiter {
	t.Helper()
	l, err := New(store, "test", Params{Algorithm: TokenBucket, Capacity: capacity, RatePerSec: rate})
	if err != nil {
		t.Fatalf("new token bucket: %v", err)
	}
	return l
}

func newSW(t *testing.T, store Store, window time.Duration, limit int64) Limiter {
	t.Helper()
	l, err := New(store, "test", Params{Algorithm: SlidingWindow, Window: window, Limit: limit})
	if err != nil {
		t.Fatalf("new sliding window: %v", err)
	}
	return l
}

func TestTokenBucket_AllowsBurstThenBlocks(t *testing.T) {
	ctx := context.Background()
	for _, mk := range stores() {
		f := mk(t)
		t.Run(f.name, func(t *testing.T) {
			tb := newTB(t, f.make(t), 5, 1.0)
			for i := 0; i < 5; i++ {
				if r, err := tb.Allow(ctx, "user1"); err != nil || !r.Allowed {
					t.Fatalf("request %d should be allowed (burst within capacity): %v %+v", i, err, r)
				}
			}
			r, _ := tb.Allow(ctx, "user1")
			if r.Allowed {
				t.Fatal("6th request should be blocked: bucket empty")
			}
			if r.RetryAfter <= 0 {
				t.Fatal("blocked request should report a positive RetryAfter")
			}
		})
	}
}

func TestTokenBucket_RefillsOverTime(t *testing.T) {
	ctx := context.Background()
	for _, mk := range stores() {
		f := mk(t)
		if f.name == "redis" {
			// miniredis FastForward only ages TTLs, not the script's now_ms
			// arg which uses the real wall clock, so deterministic refill
			// timing can't be controlled here. Covered by the memory backend.
			continue
		}
		t.Run(f.name, func(t *testing.T) {
			tb := newTB(t, f.make(t), 5, 2.0) // 2 tokens/sec
			for i := 0; i < 5; i++ {
				if r, _ := tb.Allow(ctx, "u"); !r.Allowed {
					t.Fatalf("drain %d unexpectedly blocked", i)
				}
			}
			if r, _ := tb.Allow(ctx, "u"); r.Allowed {
				t.Fatal("should be empty")
			}
			f.advance(1 * time.Second) // 2 tokens refill
			for i := 0; i < 2; i++ {
				if r, _ := tb.Allow(ctx, "u"); !r.Allowed {
					t.Fatalf("after refill, request %d should be allowed", i)
				}
			}
			if r, _ := tb.Allow(ctx, "u"); r.Allowed {
				t.Fatal("only 2 tokens should have refilled in 1s at 2 tokens/sec")
			}
		})
	}
}

func TestTokenBucket_PerKeyIsolation(t *testing.T) {
	ctx := context.Background()
	for _, mk := range stores() {
		f := mk(t)
		t.Run(f.name, func(t *testing.T) {
			tb := newTB(t, f.make(t), 2, 1.0)
			tb.Allow(ctx, "A")
			tb.Allow(ctx, "A")
			if r, _ := tb.Allow(ctx, "A"); r.Allowed {
				t.Fatal("user A should be exhausted")
			}
			if r, _ := tb.Allow(ctx, "B"); !r.Allowed {
				t.Fatal("user B should have a full bucket")
			}
		})
	}
}

func TestSlidingWindow_EnforcesLimit(t *testing.T) {
	ctx := context.Background()
	for _, mk := range stores() {
		f := mk(t)
		t.Run(f.name, func(t *testing.T) {
			sw := newSW(t, f.make(t), time.Second, 3)
			for i := 0; i < 3; i++ {
				if r, _ := sw.Allow(ctx, "u"); !r.Allowed {
					t.Fatalf("request %d within limit should be allowed", i)
				}
			}
			if r, _ := sw.Allow(ctx, "u"); r.Allowed {
				t.Fatal("4th request in window should be blocked")
			}
		})
	}
}

func TestSlidingWindow_BoundaryRollsOff(t *testing.T) {
	ctx := context.Background()
	// Memory backend only: deterministic clock control of the window edge.
	mk := stores()[0]
	f := mk(t)
	sw := newSW(t, f.make(t), time.Second, 2)
	sw.Allow(ctx, "u")
	sw.Allow(ctx, "u")
	if r, _ := sw.Allow(ctx, "u"); r.Allowed {
		t.Fatal("3rd request at t=0 should be blocked")
	}
	f.advance(1100 * time.Millisecond)
	if r, _ := sw.Allow(ctx, "u"); !r.Allowed {
		t.Fatal("after window slides, request should be allowed again")
	}
}

func TestSlidingWindow_ConcurrentAtomicity(t *testing.T) {
	ctx := context.Background()
	for _, mk := range stores() {
		f := mk(t)
		t.Run(f.name, func(t *testing.T) {
			const limit = 50
			sw := newSW(t, f.make(t), time.Second, limit)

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
		})
	}
}

func TestTokenBucket_ConcurrentAtomicity(t *testing.T) {
	ctx := context.Background()
	for _, mk := range stores() {
		f := mk(t)
		t.Run(f.name, func(t *testing.T) {
			const capacity = 40
			tb := newTB(t, f.make(t), capacity, 0.0001) // negligible refill

			var (
				allowed int64
				mu      sync.Mutex
				wg      sync.WaitGroup
			)
			for i := 0; i < 300; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if r, err := tb.Allow(ctx, "shared"); err == nil && r.Allowed {
						mu.Lock()
						allowed++
						mu.Unlock()
					}
				}()
			}
			wg.Wait()
			if allowed != capacity {
				t.Fatalf("expected exactly %d allowed (capacity) under concurrency, got %d", capacity, allowed)
			}
		})
	}
}

func TestNew_UnknownAlgorithm(t *testing.T) {
	st := NewMemoryStore()
	t.Cleanup(func() { _ = st.Close() })
	if _, err := New(st, "p", Params{Algorithm: "bogus"}); err == nil {
		t.Fatal("expected error for unknown algorithm")
	}
}

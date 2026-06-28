package limiter

import (
	"context"
	"time"
)

// Store is the pluggable backend a limiter uses to perform its atomic
// read-modify-write. Implementations must apply the algorithm atomically per
// key so that concurrent callers never over-admit.
//
// Two implementations ship: MemoryStore (default, in-process) and RedisStore
// (distributed). Keeping the algorithm inside the Store lets each backend use
// the right atomicity primitive — a sharded mutex for memory, an atomic Lua
// script for Redis — while the gateway code stays backend-agnostic.
type Store interface {
	// TokenBucket consumes one token from the bucket at key, refilling it to at
	// most capacity at ratePerSec since the last access.
	TokenBucket(ctx context.Context, key string, capacity int64, ratePerSec float64) (Result, error)

	// SlidingWindow records one request against key if fewer than limit
	// requests fall within the trailing window.
	SlidingWindow(ctx context.Context, key string, window time.Duration, limit int64) (Result, error)

	// Close releases any resources held by the store.
	Close() error
}

// retryAfterMs converts a millisecond hint into a Result-friendly Duration,
// clamped to be non-negative.
func msToDur(ms int64) time.Duration {
	if ms < 0 {
		ms = 0
	}
	return time.Duration(ms) * time.Millisecond
}

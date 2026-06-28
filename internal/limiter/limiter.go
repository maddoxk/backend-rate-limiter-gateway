// Package limiter provides distributed rate limiting with two algorithms and a
// pluggable backing store.
//
// Two algorithms are implemented, both correct under concurrency:
//
//   - Token Bucket: smooth, allows short bursts up to the bucket capacity and
//     refills at a steady rate.
//   - Sliding Window: precise count of requests in a moving time window using a
//     sorted log, eliminating the boundary-burst problem of fixed windows.
//
// Each algorithm runs against a Store (see store.go). Two stores ship:
//
//   - MemoryStore: a pure-Go, sharded, in-process store. It is the default and
//     requires no external services, so tests and local load runs capture real
//     numbers with zero dependencies.
//   - RedisStore: an atomic, Lua-backed store that makes the limiter correct
//     across many gateway replicas sharing one Redis.
//
// The algorithm logic lives in the Store implementations because the two
// backends need different atomicity primitives (a mutex-guarded map vs. a Lua
// script). The Limiter type below is a thin, configured handle over a Store.
package limiter

import (
	"context"
	"time"
)

// Algorithm identifies a rate limiting strategy.
type Algorithm string

const (
	TokenBucket   Algorithm = "token_bucket"
	SlidingWindow Algorithm = "sliding_window"
)

// Result is the outcome of a single limiter check.
type Result struct {
	Allowed    bool
	Remaining  int64         // tokens / requests left in the window
	RetryAfter time.Duration // hint for clients when not allowed
}

// Limiter is the common interface for all rate limiting algorithms.
type Limiter interface {
	// Allow reports whether one unit of work for key may proceed now.
	Allow(ctx context.Context, key string) (Result, error)
	// Name returns the algorithm identifier.
	Name() Algorithm
}

// Clock abstracts time so tests can use a deterministic fake clock.
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// RealClock is the production clock backed by time.Now.
var RealClock Clock = realClock{}

// Params configures a limiter. Which fields apply depends on Algorithm.
type Params struct {
	Algorithm Algorithm

	// Token-bucket parameters.
	Capacity   int64   // burst size (max tokens)
	RatePerSec float64 // sustained refill rate

	// Sliding-window parameters.
	Window time.Duration // window size
	Limit  int64         // max requests per window
}

// tokenBucketLimiter and slidingWindowLimiter are thin handles binding a Store
// and a parameter set behind the Limiter interface.

type tokenBucketLimiter struct {
	store    Store
	prefix   string
	capacity int64
	rate     float64
}

func (l *tokenBucketLimiter) Name() Algorithm { return TokenBucket }

func (l *tokenBucketLimiter) Allow(ctx context.Context, key string) (Result, error) {
	return l.store.TokenBucket(ctx, l.prefix+":tb:"+key, l.capacity, l.rate)
}

type slidingWindowLimiter struct {
	store  Store
	prefix string
	window time.Duration
	limit  int64
}

func (l *slidingWindowLimiter) Name() Algorithm { return SlidingWindow }

func (l *slidingWindowLimiter) Allow(ctx context.Context, key string) (Result, error) {
	return l.store.SlidingWindow(ctx, l.prefix+":sw:"+key, l.window, l.limit)
}

// New builds a Limiter for the given parameters backed by store.
func New(store Store, prefix string, p Params) (Limiter, error) {
	switch p.Algorithm {
	case TokenBucket:
		return &tokenBucketLimiter{store: store, prefix: prefix, capacity: p.Capacity, rate: p.RatePerSec}, nil
	case SlidingWindow:
		return &slidingWindowLimiter{store: store, prefix: prefix, window: p.Window, limit: p.Limit}, nil
	default:
		return nil, &UnknownAlgorithmError{Algorithm: p.Algorithm}
	}
}

// UnknownAlgorithmError is returned by New for an unrecognised algorithm.
type UnknownAlgorithmError struct{ Algorithm Algorithm }

func (e *UnknownAlgorithmError) Error() string {
	return "limiter: unknown algorithm " + string(e.Algorithm)
}

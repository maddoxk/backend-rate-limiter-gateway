// Package limiter provides distributed rate limiting algorithms backed by Redis.
//
// Two algorithms are implemented, both using atomic Lua scripts so they are
// correct under concurrency across many gateway replicas:
//
//   - Token Bucket: smooth, allows short bursts up to the bucket capacity and
//     refills at a steady rate.
//   - Sliding Window: precise count of requests in a moving time window using a
//     sorted set, eliminating the boundary-burst problem of fixed windows.
package limiter

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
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

// RedisClient is the subset of the go-redis API the limiters require.
// Using an interface keeps the limiters testable.
type RedisClient interface {
	EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) *redis.Cmd
	ScriptLoad(ctx context.Context, script string) *redis.StringCmd
}

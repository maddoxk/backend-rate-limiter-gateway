package limiter

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"
)

// slidingWindowScript implements a precise sliding-window log using a sorted set.
//
// KEYS[1] = window key
// ARGV[1] = window size in milliseconds
// ARGV[2] = limit (max requests per window)
// ARGV[3] = now (unix milliseconds)
// ARGV[4] = unique member (e.g. now-nanos + atomic seq) to avoid collisions
//
// Old entries outside the window are trimmed, the current count is checked,
// and only on success is the new request recorded. Returns
// {allowed (1/0), remaining (int), retry_after_ms (int)}.
const slidingWindowScript = `
local key    = KEYS[1]
local window = tonumber(ARGV[1])
local limit  = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local member = ARGV[4]

local clear_before = now_ms - window
redis.call("ZREMRANGEBYSCORE", key, 0, clear_before)

local count = redis.call("ZCARD", key)

local allowed = 0
local retry_after_ms = 0
if count < limit then
  redis.call("ZADD", key, now_ms, member)
  allowed = 1
  count = count + 1
else
  -- Retry after the oldest in-window entry ages out.
  local oldest = redis.call("ZRANGE", key, 0, 0, "WITHSCORES")
  if oldest[2] then
    retry_after_ms = math.max(0, (tonumber(oldest[2]) + window) - now_ms)
  end
end

redis.call("PEXPIRE", key, window)

local remaining = math.max(0, limit - count)
return {allowed, remaining, retry_after_ms}
`

// SlidingWindowLimiter implements a precise sliding-window log on Redis.
type SlidingWindowLimiter struct {
	rdb    RedisClient
	clock  Clock
	sha    string
	window time.Duration
	limit  int64
	prefix string
	seq    uint64 // atomic; guarantees unique sorted-set members under concurrency
}

// NewSlidingWindow creates a sliding-window limiter allowing limit requests per
// window. It loads the Lua script into Redis.
func NewSlidingWindow(ctx context.Context, rdb RedisClient, prefix string, window time.Duration, limit int64, clock Clock) (*SlidingWindowLimiter, error) {
	if clock == nil {
		clock = RealClock
	}
	sha, err := rdb.ScriptLoad(ctx, slidingWindowScript).Result()
	if err != nil {
		return nil, fmt.Errorf("load sliding window script: %w", err)
	}
	return &SlidingWindowLimiter{
		rdb: rdb, clock: clock, sha: sha,
		window: window, limit: limit, prefix: prefix,
	}, nil
}

func (s *SlidingWindowLimiter) Name() Algorithm { return SlidingWindow }

// Allow records one request for key if under the window limit.
func (s *SlidingWindowLimiter) Allow(ctx context.Context, key string) (Result, error) {
	now := s.clock.Now()
	nowMs := now.UnixMilli()
	full := s.prefix + ":sw:" + key
	// Unique member: nanosecond timestamp + atomic per-process sequence counter.
	// The atomic counter is essential: under high concurrency many requests
	// share the same nanosecond timestamp, so without it members would collide
	// and ZADD would overwrite, under-counting the window.
	seq := atomic.AddUint64(&s.seq, 1)
	member := strconv.FormatInt(now.UnixNano(), 10) + "-" + strconv.FormatUint(seq, 10)

	res, err := s.rdb.EvalSha(ctx, s.sha, []string{full}, s.window.Milliseconds(), s.limit, nowMs, member).Result()
	if err != nil {
		if isNoScript(err) {
			if sha, lerr := s.rdb.ScriptLoad(ctx, slidingWindowScript).Result(); lerr == nil {
				s.sha = sha
				res, err = s.rdb.EvalSha(ctx, s.sha, []string{full}, s.window.Milliseconds(), s.limit, nowMs, member).Result()
			}
		}
		if err != nil {
			return Result{}, fmt.Errorf("sliding window eval: %w", err)
		}
	}
	return parseResult(res)
}

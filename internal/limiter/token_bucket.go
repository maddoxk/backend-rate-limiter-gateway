package limiter

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// tokenBucketScript atomically refills and consumes a token bucket.
//
// KEYS[1] = bucket key
// ARGV[1] = capacity (max tokens)
// ARGV[2] = refill rate (tokens per second)
// ARGV[3] = now (unix milliseconds)
// ARGV[4] = requested tokens (usually 1)
//
// The bucket is stored as a hash with fields:
//   tokens     -> current token count (float)
//   ts         -> last refill timestamp in ms
//
// Returns {allowed (1/0), remaining_tokens (int), retry_after_ms (int)}.
const tokenBucketScript = `
local key       = KEYS[1]
local capacity  = tonumber(ARGV[1])
local rate      = tonumber(ARGV[2])
local now_ms    = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local data = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])

if tokens == nil then
  tokens = capacity
  ts = now_ms
end

-- Refill based on elapsed time.
local elapsed = math.max(0, now_ms - ts) / 1000.0
tokens = math.min(capacity, tokens + elapsed * rate)

local allowed = 0
local retry_after_ms = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
else
  -- Time until enough tokens accumulate.
  local deficit = requested - tokens
  if rate > 0 then
    retry_after_ms = math.ceil((deficit / rate) * 1000)
  end
end

redis.call("HSET", key, "tokens", tokens, "ts", now_ms)
-- Expire idle buckets: time to refill from empty to full, plus slack.
local ttl = math.ceil(capacity / math.max(rate, 0.0001)) + 10
redis.call("EXPIRE", key, ttl)

return {allowed, math.floor(tokens), retry_after_ms}
`

// TokenBucketLimiter implements the token-bucket algorithm on Redis.
type TokenBucketLimiter struct {
	rdb      RedisClient
	clock    Clock
	sha      string
	capacity int64
	rate     float64
	prefix   string
}

// NewTokenBucket creates a token-bucket limiter allowing bursts up to capacity,
// refilling at ratePerSec tokens per second. It loads the Lua script into Redis.
func NewTokenBucket(ctx context.Context, rdb RedisClient, prefix string, capacity int64, ratePerSec float64, clock Clock) (*TokenBucketLimiter, error) {
	if clock == nil {
		clock = RealClock
	}
	sha, err := rdb.ScriptLoad(ctx, tokenBucketScript).Result()
	if err != nil {
		return nil, fmt.Errorf("load token bucket script: %w", err)
	}
	return &TokenBucketLimiter{
		rdb: rdb, clock: clock, sha: sha,
		capacity: capacity, rate: ratePerSec, prefix: prefix,
	}, nil
}

func (t *TokenBucketLimiter) Name() Algorithm { return TokenBucket }

// Allow consumes one token for key if available.
func (t *TokenBucketLimiter) Allow(ctx context.Context, key string) (Result, error) {
	now := t.clock.Now().UnixMilli()
	full := t.prefix + ":tb:" + key
	res, err := t.rdb.EvalSha(ctx, t.sha, []string{full}, t.capacity, t.rate, now, 1).Result()
	if err != nil {
		// Reload script if Redis was flushed (NOSCRIPT) and retry once.
		if isNoScript(err) {
			if sha, lerr := t.rdb.ScriptLoad(ctx, tokenBucketScript).Result(); lerr == nil {
				t.sha = sha
				res, err = t.rdb.EvalSha(ctx, t.sha, []string{full}, t.capacity, t.rate, now, 1).Result()
			}
		}
		if err != nil {
			return Result{}, fmt.Errorf("token bucket eval: %w", err)
		}
	}
	return parseResult(res)
}

func isNoScript(err error) bool {
	return err != nil && len(err.Error()) >= 8 && err.Error()[:8] == "NOSCRIPT"
}

func parseResult(res interface{}) (Result, error) {
	arr, ok := res.([]interface{})
	if !ok || len(arr) != 3 {
		return Result{}, fmt.Errorf("unexpected limiter reply: %v", res)
	}
	allowed := toInt(arr[0]) == 1
	remaining := toInt(arr[1])
	retryMs := toInt(arr[2])
	return Result{
		Allowed:    allowed,
		Remaining:  remaining,
		RetryAfter: time.Duration(retryMs) * time.Millisecond,
	}, nil
}

func toInt(v interface{}) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	default:
		return 0
	}
}

var _ = redis.Nil

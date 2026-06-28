package limiter

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisClient is the subset of the go-redis API the Redis store requires.
// Using an interface keeps the store testable with miniredis.
type RedisClient interface {
	EvalSha(ctx context.Context, sha1 string, keys []string, args ...interface{}) *redis.Cmd
	ScriptLoad(ctx context.Context, script string) *redis.StringCmd
	Ping(ctx context.Context) *redis.StatusCmd
	Close() error
}

// tokenBucketScript atomically refills and consumes a token bucket.
//
//	KEYS[1] = bucket key
//	ARGV[1] = capacity   ARGV[2] = rate/s   ARGV[3] = now(ms)   ARGV[4] = requested
//
// Returns {allowed(1/0), remaining_tokens(int), retry_after_ms(int)}.
const tokenBucketScript = `
local key       = KEYS[1]
local capacity  = tonumber(ARGV[1])
local rate      = tonumber(ARGV[2])
local now_ms    = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local data = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])
if tokens == nil then tokens = capacity; ts = now_ms end

local elapsed = math.max(0, now_ms - ts) / 1000.0
tokens = math.min(capacity, tokens + elapsed * rate)

local allowed = 0
local retry_after_ms = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
else
  local deficit = requested - tokens
  if rate > 0 then retry_after_ms = math.ceil((deficit / rate) * 1000) end
end

redis.call("HSET", key, "tokens", tokens, "ts", now_ms)
local ttl = math.ceil(capacity / math.max(rate, 0.0001)) + 10
redis.call("EXPIRE", key, ttl)
return {allowed, math.floor(tokens), retry_after_ms}
`

// slidingWindowScript implements a precise sliding-window log using a sorted set.
//
//	KEYS[1] = window key
//	ARGV[1] = window(ms)   ARGV[2] = limit   ARGV[3] = now(ms)   ARGV[4] = unique member
//
// Returns {allowed(1/0), remaining(int), retry_after_ms(int)}.
const slidingWindowScript = `
local key    = KEYS[1]
local window = tonumber(ARGV[1])
local limit  = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local member = ARGV[4]

redis.call("ZREMRANGEBYSCORE", key, 0, now_ms - window)
local count = redis.call("ZCARD", key)

local allowed = 0
local retry_after_ms = 0
if count < limit then
  redis.call("ZADD", key, now_ms, member)
  allowed = 1
  count = count + 1
else
  local oldest = redis.call("ZRANGE", key, 0, 0, "WITHSCORES")
  if oldest[2] then
    retry_after_ms = math.max(0, (tonumber(oldest[2]) + window) - now_ms)
  end
end

redis.call("PEXPIRE", key, window)
return {allowed, math.max(0, limit - count), retry_after_ms}
`

// RedisStore is a distributed rate-limit store. Each operation runs as a single
// atomic Lua script, so the limit is enforced correctly even when many gateway
// replicas share one Redis.
type RedisStore struct {
	rdb       RedisClient
	tbSHA     string
	swSHA     string
	seq       uint64 // atomic; unique sorted-set members under concurrency
	clockNano func() int64
}

// NewRedisStore loads the Lua scripts into Redis and returns a store.
func NewRedisStore(ctx context.Context, rdb RedisClient) (*RedisStore, error) {
	tbSHA, err := rdb.ScriptLoad(ctx, tokenBucketScript).Result()
	if err != nil {
		return nil, fmt.Errorf("load token bucket script: %w", err)
	}
	swSHA, err := rdb.ScriptLoad(ctx, slidingWindowScript).Result()
	if err != nil {
		return nil, fmt.Errorf("load sliding window script: %w", err)
	}
	return &RedisStore{
		rdb:       rdb,
		tbSHA:     tbSHA,
		swSHA:     swSHA,
		clockNano: func() int64 { return time.Now().UnixNano() },
	}, nil
}

// TokenBucket runs the token-bucket Lua script atomically.
func (s *RedisStore) TokenBucket(ctx context.Context, key string, capacity int64, ratePerSec float64) (Result, error) {
	now := time.Now().UnixMilli()
	res, err := s.eval(ctx, &s.tbSHA, tokenBucketScript, key, capacity, ratePerSec, now, 1)
	if err != nil {
		return Result{}, fmt.Errorf("token bucket eval: %w", err)
	}
	return res, nil
}

// SlidingWindow runs the sliding-window Lua script atomically. A nanosecond
// timestamp plus an atomic per-process sequence makes each sorted-set member
// unique even when many requests share a nanosecond, preventing under-counting.
func (s *RedisStore) SlidingWindow(ctx context.Context, key string, window time.Duration, limit int64) (Result, error) {
	now := time.Now()
	seq := atomic.AddUint64(&s.seq, 1)
	member := strconv.FormatInt(now.UnixNano(), 10) + "-" + strconv.FormatUint(seq, 10)
	res, err := s.eval(ctx, &s.swSHA, slidingWindowScript, key, window.Milliseconds(), limit, now.UnixMilli(), member)
	if err != nil {
		return Result{}, fmt.Errorf("sliding window eval: %w", err)
	}
	return res, nil
}

// eval runs a preloaded script by SHA, transparently reloading it if Redis was
// flushed (NOSCRIPT) and retrying once.
func (s *RedisStore) eval(ctx context.Context, sha *string, script, key string, args ...interface{}) (Result, error) {
	res, err := s.rdb.EvalSha(ctx, *sha, []string{key}, args...).Result()
	if err != nil && isNoScript(err) {
		if newSHA, lerr := s.rdb.ScriptLoad(ctx, script).Result(); lerr == nil {
			*sha = newSHA
			res, err = s.rdb.EvalSha(ctx, *sha, []string{key}, args...).Result()
		}
	}
	if err != nil {
		return Result{}, err
	}
	return parseResult(res)
}

// Close closes the underlying Redis client.
func (s *RedisStore) Close() error { return s.rdb.Close() }

func isNoScript(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "NOSCRIPT")
}

func parseResult(res interface{}) (Result, error) {
	arr, ok := res.([]interface{})
	if !ok || len(arr) != 3 {
		return Result{}, fmt.Errorf("unexpected limiter reply: %v", res)
	}
	return Result{
		Allowed:    toInt(arr[0]) == 1,
		Remaining:  toInt(arr[1]),
		RetryAfter: msToDur(toInt(arr[2])),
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

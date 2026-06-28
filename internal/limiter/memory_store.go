package limiter

import (
	"context"
	"hash/fnv"
	"math"
	"sort"
	"sync"
	"time"
)

// MemoryStore is an in-process rate-limit store. It is the default backend and
// requires no external services, which makes tests and local load runs fully
// self-contained.
//
// Keys are sharded across N independent mutexes to cut lock contention under
// high concurrency: each shard owns a disjoint subset of keys, so unrelated
// keys never block one another. A background janitor evicts idle entries so
// memory does not grow without bound.
type MemoryStore struct {
	clock  Clock
	shards []*memShard
	mask   uint32

	stopOnce sync.Once
	stop     chan struct{}
}

type memShard struct {
	mu      sync.Mutex
	buckets map[string]*tokenState
	windows map[string]*windowState
}

type tokenState struct {
	tokens   float64
	tsMs     int64
	lastSeen int64
}

type windowState struct {
	// stamps holds the millisecond timestamps of in-window requests, kept
	// sorted ascending. Old entries are trimmed on each access.
	stamps   []int64
	lastSeen int64
}

// MemoryOption configures a MemoryStore.
type MemoryOption func(*memCfg)

type memCfg struct {
	clock  Clock
	shards int
}

// WithClock sets a custom clock (used by deterministic tests).
func WithClock(c Clock) MemoryOption { return func(m *memCfg) { m.clock = c } }

// WithShards overrides the shard count (rounded up to a power of two).
func WithShards(n int) MemoryOption { return func(m *memCfg) { m.shards = n } }

// NewMemoryStore creates an in-process store. By default it uses 64 shards and
// the real clock, and starts a janitor that evicts entries idle for >10 minutes.
func NewMemoryStore(opts ...MemoryOption) *MemoryStore {
	cfg := memCfg{clock: RealClock, shards: 64}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.clock == nil {
		cfg.clock = RealClock
	}
	n := nextPow2(cfg.shards)
	m := &MemoryStore{
		clock:  cfg.clock,
		shards: make([]*memShard, n),
		mask:   uint32(n - 1),
		stop:   make(chan struct{}),
	}
	for i := range m.shards {
		m.shards[i] = &memShard{
			buckets: make(map[string]*tokenState),
			windows: make(map[string]*windowState),
		}
	}
	go m.janitor()
	return m
}

func (m *MemoryStore) shard(key string) *memShard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return m.shards[h.Sum32()&m.mask]
}

// TokenBucket implements the token-bucket algorithm with a mutex-guarded
// per-key bucket. Refill is computed lazily from elapsed time on each access.
func (m *MemoryStore) TokenBucket(_ context.Context, key string, capacity int64, ratePerSec float64) (Result, error) {
	nowMs := m.clock.Now().UnixMilli()
	sh := m.shard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	st := sh.buckets[key]
	if st == nil {
		st = &tokenState{tokens: float64(capacity), tsMs: nowMs}
		sh.buckets[key] = st
	}
	// Lazy refill since last access.
	elapsed := math.Max(0, float64(nowMs-st.tsMs)) / 1000.0
	st.tokens = math.Min(float64(capacity), st.tokens+elapsed*ratePerSec)
	st.tsMs = nowMs
	st.lastSeen = nowMs

	res := Result{}
	if st.tokens >= 1 {
		st.tokens -= 1
		res.Allowed = true
	} else {
		deficit := 1 - st.tokens
		if ratePerSec > 0 {
			res.RetryAfter = msToDur(int64(math.Ceil((deficit / ratePerSec) * 1000)))
		}
	}
	res.Remaining = int64(math.Floor(st.tokens))
	return res, nil
}

// SlidingWindow implements a precise sliding-window log: it trims entries older
// than the window, admits the request only if the in-window count is below
// limit, and records its timestamp on success.
func (m *MemoryStore) SlidingWindow(_ context.Context, key string, window time.Duration, limit int64) (Result, error) {
	now := m.clock.Now()
	nowMs := now.UnixMilli()
	winMs := window.Milliseconds()
	cutoff := nowMs - winMs

	sh := m.shard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	st := sh.windows[key]
	if st == nil {
		st = &windowState{}
		sh.windows[key] = st
	}
	// Trim entries that have aged out of the window. stamps is sorted ascending,
	// so the survivors are a suffix; find the first in-window index.
	idx := sort.Search(len(st.stamps), func(i int) bool { return st.stamps[i] > cutoff })
	if idx > 0 {
		st.stamps = append(st.stamps[:0], st.stamps[idx:]...)
	}
	st.lastSeen = nowMs

	res := Result{}
	if int64(len(st.stamps)) < limit {
		st.stamps = append(st.stamps, nowMs)
		res.Allowed = true
	} else {
		// Retry after the oldest in-window entry ages out.
		oldest := st.stamps[0]
		res.RetryAfter = msToDur((oldest + winMs) - nowMs)
	}
	rem := limit - int64(len(st.stamps))
	if rem < 0 {
		rem = 0
	}
	res.Remaining = rem
	return res, nil
}

// Close stops the background janitor.
func (m *MemoryStore) Close() error {
	m.stopOnce.Do(func() { close(m.stop) })
	return nil
}

// janitor periodically evicts entries that have not been touched for a while so
// the maps do not grow without bound for one-off keys.
func (m *MemoryStore) janitor() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	const idleMs = int64(10 * 60 * 1000) // 10 minutes
	for {
		select {
		case <-m.stop:
			return
		case <-ticker.C:
			cutoff := m.clock.Now().UnixMilli() - idleMs
			for _, sh := range m.shards {
				sh.mu.Lock()
				for k, st := range sh.buckets {
					if st.lastSeen < cutoff {
						delete(sh.buckets, k)
					}
				}
				for k, st := range sh.windows {
					if st.lastSeen < cutoff {
						delete(sh.windows, k)
					}
				}
				sh.mu.Unlock()
			}
		}
	}
}

func nextPow2(n int) int {
	if n < 1 {
		return 1
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// Command loadtest is a concurrent HTTP load driver for the gateway.
//
// It fires a fixed number of requests per scenario at a target concurrency,
// records per-request latency and status, computes throughput and latency
// percentiles (p50/p95/p99) and the 429 (rate-limited) rate, and writes the
// aggregated results to a JSON file for the benchmark dashboard.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Scenario describes one load run against a route.
type Scenario struct {
	Name        string `json:"name"`
	Algorithm   string `json:"algorithm"`
	Path        string `json:"path"`
	Requests    int    `json:"requests"`
	Concurrency int    `json:"concurrency"`
	// Clients is the number of distinct simulated client IPs the requests are
	// spread over (via X-Forwarded-For). 1 = single hammering client (worst
	// case 429 burst); many = realistic multi-tenant traffic.
	Clients     int    `json:"clients"`
	Description string `json:"description"`
}

// Result is the aggregated outcome of a scenario, written to JSON.
type Result struct {
	Scenario
	DurationSec   float64 `json:"duration_sec"`
	Throughput    float64 `json:"throughput_rps"`
	Total         int64   `json:"total"`
	Status2xx     int64   `json:"status_2xx"`
	Status429     int64   `json:"status_429"`
	StatusOther   int64   `json:"status_other"`
	Errors        int64   `json:"errors"`
	RateLimitedPc float64 `json:"rate_limited_pct"`
	P50ms         float64 `json:"p50_ms"`
	P95ms         float64 `json:"p95_ms"`
	P99ms         float64 `json:"p99_ms"`
	MaxMs         float64 `json:"max_ms"`
}

// Report is the top-level JSON document committed to the repo.
type Report struct {
	GeneratedAt string   `json:"generated_at"`
	Target      string   `json:"target"`
	Backend     string   `json:"backend"`
	GoVersion   string   `json:"go_version"`
	NumCPU      int      `json:"num_cpu"`
	Results     []Result `json:"results"`
}

func main() {
	target := flag.String("target", "http://localhost:8080", "gateway base URL")
	out := flag.String("out", "bench/results.json", "output JSON file")
	requests := flag.Int("requests", 20000, "requests per scenario")
	concurrency := flag.Int("concurrency", 200, "concurrent workers")
	backend := flag.String("backend", "memory", "limiter backend the target gateway is using (for the report)")
	flag.Parse()

	scenarios := []Scenario{
		{
			Name: "token_bucket_single_client_burst", Algorithm: "token_bucket", Path: "/api/tokens",
			Requests: *requests, Concurrency: *concurrency, Clients: 1,
			Description: "Token bucket (cap 50, 200/s) hammered by ONE client: worst-case burst, most requests shed with 429.",
		},
		{
			Name: "sliding_window_single_client_overload", Algorithm: "sliding_window", Path: "/api/window",
			Requests: *requests, Concurrency: *concurrency, Clients: 1,
			Description: "Sliding window (100/s) sustained overload from ONE client: precise per-window admission, rest 429.",
		},
		{
			Name: "sliding_window_strict_single_client", Algorithm: "sliding_window", Path: "/api/strict",
			Requests: *requests, Concurrency: *concurrency, Clients: 1,
			Description: "Strict sliding window (20/s) from ONE client: aggressive 429 rejection under burst.",
		},
		{
			Name: "token_bucket_multi_tenant", Algorithm: "token_bucket", Path: "/api/tokens",
			Requests: *requests, Concurrency: *concurrency, Clients: 2000,
			Description: "Token bucket across 2000 distinct client IPs: realistic multi-tenant traffic, most requests admitted.",
		},
		{
			Name: "sliding_window_multi_tenant", Algorithm: "sliding_window", Path: "/api/window",
			Requests: *requests, Concurrency: *concurrency, Clients: 2000,
			Description: "Sliding window across 2000 distinct client IPs: per-client isolation keeps healthy clients flowing.",
		},
	}

	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        2048,
			MaxIdleConnsPerHost: 2048,
			MaxConnsPerHost:     0,
			IdleConnTimeout:     30 * time.Second,
		},
	}

	report := Report{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Target:      *target,
		Backend:     *backend,
		GoVersion:   goVersion(),
		NumCPU:      runtime.NumCPU(),
	}

	for _, sc := range scenarios {
		fmt.Printf("=> running scenario %q (%d req, %d workers) ...\n", sc.Name, sc.Requests, sc.Concurrency)
		res := runScenario(client, *target, sc)
		report.Results = append(report.Results, res)
		fmt.Printf("   %.0f rps | p50=%.2fms p95=%.2fms p99=%.2fms | 429=%.1f%% (%d/%d)\n",
			res.Throughput, res.P50ms, res.P95ms, res.P99ms, res.RateLimitedPc, res.Status429, res.Total)
	}

	if err := os.MkdirAll(dir(*out), 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "mkdir:", err)
		os.Exit(1)
	}
	f, err := os.Create(*out)
	if err != nil {
		fmt.Fprintln(os.Stderr, "create:", err)
		os.Exit(1)
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		fmt.Fprintln(os.Stderr, "encode:", err)
		os.Exit(1)
	}
	fmt.Printf("=> wrote %s\n", *out)
}

func runScenario(client *http.Client, base string, sc Scenario) Result {
	var (
		s2xx, s429, sOther, errs int64
		latMu                    sync.Mutex
		lats                     = make([]float64, 0, sc.Requests)
	)

	jobs := make(chan struct{}, sc.Requests)
	for i := 0; i < sc.Requests; i++ {
		jobs <- struct{}{}
	}
	close(jobs)

	url := base + sc.Path
	clients := sc.Clients
	if clients < 1 {
		clients = 1
	}
	start := time.Now()
	var wg sync.WaitGroup
	var reqSeq int64
	for w := 0; w < sc.Concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				reqStart := time.Now()
				req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
				// Spread load across `clients` simulated client IPs so the
				// gateway rate-limits per client, not per process.
				n := atomic.AddInt64(&reqSeq, 1) % int64(clients)
				req.Header.Set("X-Forwarded-For", fmt.Sprintf("10.%d.%d.%d", (n>>16)&0xff, (n>>8)&0xff, n&0xff))
				resp, err := client.Do(req)
				elapsed := time.Since(reqStart).Seconds() * 1000.0
				if err != nil {
					atomic.AddInt64(&errs, 1)
					continue
				}
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				switch {
				case resp.StatusCode >= 200 && resp.StatusCode < 300:
					atomic.AddInt64(&s2xx, 1)
				case resp.StatusCode == http.StatusTooManyRequests:
					atomic.AddInt64(&s429, 1)
				default:
					atomic.AddInt64(&sOther, 1)
				}
				latMu.Lock()
				lats = append(lats, elapsed)
				latMu.Unlock()
			}
		}()
	}
	wg.Wait()
	dur := time.Since(start).Seconds()

	total := s2xx + s429 + sOther
	sort.Float64s(lats)
	res := Result{
		Scenario:    sc,
		DurationSec: round(dur, 3),
		Total:       total,
		Status2xx:   s2xx,
		Status429:   s429,
		StatusOther: sOther,
		Errors:      errs,
		P50ms:       round(pct(lats, 50), 2),
		P95ms:       round(pct(lats, 95), 2),
		P99ms:       round(pct(lats, 99), 2),
		MaxMs:       round(pct(lats, 100), 2),
	}
	if dur > 0 {
		res.Throughput = round(float64(total)/dur, 1)
	}
	if total > 0 {
		res.RateLimitedPc = round(float64(s429)/float64(total)*100, 1)
	}
	return res
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if p >= 100 {
		return sorted[len(sorted)-1]
	}
	idx := int((p / 100.0) * float64(len(sorted)))
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func round(v float64, places int) float64 {
	pow := 1.0
	for i := 0; i < places; i++ {
		pow *= 10
	}
	return float64(int64(v*pow+0.5)) / pow
}

func dir(path string) string {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '/' {
			return path[:i]
		}
	}
	return "."
}

func goVersion() string {
	return runtime.Version()
}

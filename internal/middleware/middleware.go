// Package middleware provides the gateway's HTTP middleware chain:
// structured logging, distributed rate limiting and Prometheus metrics.
package middleware

import (
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/maddoxk/backend-rate-limiter-gateway/internal/metrics"
	"github.com/maddoxk/backend-rate-limiter-gateway/internal/proxy"
)

// statusRecorder captures the response status code for logging/metrics.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// clientKey derives the rate-limit key from the client IP (X-Forwarded-For aware).
func clientKey(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		// First IP in the list is the original client.
		if i := indexByte(xff, ','); i >= 0 {
			return trimSpace(xff[:i])
		}
		return trimSpace(xff)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}

func trimSpace(s string) string {
	start, end := 0, len(s)
	for start < end && s[start] == " "[0] {
		start++
	}
	for end > start && s[end-1] == " "[0] {
		end--
	}
	return s[start:end]
}

// Chain builds the full middleware stack around the reverse proxy.
//
// Order (outermost first): logging -> metrics -> rate limit -> proxy.
// Rate limiting runs closest to the proxy so rejected requests still get logged
// and counted.
func Chain(router *proxy.Router, rp http.Handler, m *metrics.Metrics, logger *slog.Logger) http.Handler {
	return logging(logger, metricsMW(m, router, rateLimit(router, m, logger, rp)))
}

func logging(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: 200}
		next.ServeHTTP(rec, r)
		logger.Info("request",
			slog.String("method", r.Method),
			slog.String("path", r.URL.Path),
			slog.Int("status", rec.status),
			slog.String("client", clientKey(r)),
			slog.Duration("duration", time.Since(start)),
		)
	})
}

func metricsMW(m *metrics.Metrics, router *proxy.Router, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		routeLabel := "unmatched"
		if rt := router.Match(r.URL.Path); rt != nil {
			routeLabel = rt.PathPrefix
		}
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: 200}
		next.ServeHTTP(rec, r)
		m.Latency.WithLabelValues(routeLabel).Observe(time.Since(start).Seconds())
		m.Requests.WithLabelValues(routeLabel, r.Method, strconv.Itoa(rec.status)).Inc()
	})
}

func rateLimit(router *proxy.Router, m *metrics.Metrics, logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		route := router.Match(r.URL.Path)
		if route == nil {
			// No limiter configured for this path: pass through.
			next.ServeHTTP(w, r)
			return
		}
		key := clientKey(r)
		res, err := route.Limiter.Allow(r.Context(), key)
		if err != nil {
			// Fail open on limiter errors so a Redis blip does not take down
			// the gateway, but log loudly.
			logger.Error("limiter error, failing open",
				slog.String("route", route.PathPrefix),
				slog.String("error", err.Error()))
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(res.Remaining, 10))
		if !res.Allowed {
			retry := int(res.RetryAfter.Seconds())
			if retry < 1 {
				retry = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(retry))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate limit exceeded"}`))
			m.RateLimited.WithLabelValues(route.PathPrefix, string(route.Algorithm)).Inc()
			return
		}
		next.ServeHTTP(w, r)
	})
}

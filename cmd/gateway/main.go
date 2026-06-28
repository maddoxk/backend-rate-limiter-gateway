// Command gateway is a reverse-proxy / API gateway with distributed rate
// limiting backed by Redis. It exposes Prometheus metrics on /metrics and a
// /healthz endpoint.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"github.com/maddoxk/backend-rate-limiter-gateway/internal/config"
	"github.com/maddoxk/backend-rate-limiter-gateway/internal/limiter"
	"github.com/maddoxk/backend-rate-limiter-gateway/internal/metrics"
	"github.com/maddoxk/backend-rate-limiter-gateway/internal/middleware"
	"github.com/maddoxk/backend-rate-limiter-gateway/internal/proxy"
)

func main() {
	cfgPath := flag.String("config", "config.yaml", "path to gateway config file")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		logger.Error("config load failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Build the pluggable limiter store. Memory is the default and needs no
	// external services; Redis is opt-in for multi-replica deployments.
	var (
		store limiter.Store
		rdb   limiter.RedisClient
	)
	switch cfg.Store {
	case config.BackendRedis:
		rdb = redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
		pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
		if err := rdb.Ping(pingCtx).Err(); err != nil {
			pingCancel()
			logger.Error("redis ping failed", slog.String("addr", cfg.RedisAddr), slog.String("error", err.Error()))
			os.Exit(1)
		}
		pingCancel()
		store, err = limiter.NewRedisStore(ctx, rdb)
		if err != nil {
			logger.Error("redis store init failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
	default:
		store = limiter.NewMemoryStore()
	}
	defer store.Close()

	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewGoCollector())
	m := metrics.New(reg)

	router, err := proxy.BuildRouter(cfg, store)
	if err != nil {
		logger.Error("router build failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	rp, err := proxy.NewReverseProxy(cfg.Upstream)
	if err != nil {
		logger.Error("proxy build failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	gatewayHandler := middleware.Chain(router, rp, m, logger)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if rdb != nil {
			if err := rdb.Ping(r.Context()).Err(); err != nil {
				http.Error(w, "redis unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	// Everything else flows through the rate-limited proxy.
	mux.Handle("/", gatewayHandler)

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("gateway starting",
			slog.String("listen", cfg.Listen),
			slog.String("upstream", cfg.Upstream),
			slog.String("redis", cfg.RedisAddr),
			slog.Int("routes", len(cfg.Routes)))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("server error", slog.String("error", err.Error()))
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	logger.Info("shutting down")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	_ = srv.Shutdown(shutdownCtx)
}

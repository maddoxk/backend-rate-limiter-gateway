// Package proxy wires per-route rate limiting onto a reverse proxy.
package proxy

import (
	"context"
	"sort"
	"strings"

	"github.com/maddoxk/backend-rate-limiter-gateway/internal/config"
	"github.com/maddoxk/backend-rate-limiter-gateway/internal/limiter"
)

// Route binds a path prefix to a configured limiter.
type Route struct {
	PathPrefix string
	Algorithm  limiter.Algorithm
	Limiter    limiter.Limiter
}

// Router resolves a request path to the most specific matching route.
type Router struct {
	routes []Route
}

// BuildRouter constructs limiters for every configured route and returns a
// Router that matches by longest path prefix.
func BuildRouter(ctx context.Context, cfg *config.Config, rdb limiter.RedisClient, clock limiter.Clock) (*Router, error) {
	routes := make([]Route, 0, len(cfg.Routes))
	for _, rc := range cfg.Routes {
		var (
			lim limiter.Limiter
			err error
		)
		switch rc.Algorithm {
		case limiter.TokenBucket:
			lim, err = limiter.NewTokenBucket(ctx, rdb, cfg.KeyPrefix+rc.PathPrefix, rc.Capacity, rc.RatePerSec, clock)
		case limiter.SlidingWindow:
			lim, err = limiter.NewSlidingWindow(ctx, rdb, cfg.KeyPrefix+rc.PathPrefix, rc.Window.StdDuration(), rc.Limit, clock)
		}
		if err != nil {
			return nil, err
		}
		routes = append(routes, Route{PathPrefix: rc.PathPrefix, Algorithm: rc.Algorithm, Limiter: lim})
	}
	// Longest prefix first so the most specific route wins.
	sort.Slice(routes, func(i, j int) bool {
		return len(routes[i].PathPrefix) > len(routes[j].PathPrefix)
	})
	return &Router{routes: routes}, nil
}

// Match returns the route governing path, or nil if none applies.
func (r *Router) Match(path string) *Route {
	for i := range r.routes {
		if strings.HasPrefix(path, r.routes[i].PathPrefix) {
			return &r.routes[i]
		}
	}
	return nil
}

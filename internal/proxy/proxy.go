package proxy

import (
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
)

// NewReverseProxy returns an httputil.ReverseProxy targeting upstream, with a
// custom error handler that surfaces upstream failures as 502s.
func NewReverseProxy(upstream string) (*httputil.ReverseProxy, error) {
	target, err := url.Parse(upstream)
	if err != nil {
		return nil, fmt.Errorf("parse upstream %q: %w", upstream, err)
	}
	rp := httputil.NewSingleHostReverseProxy(target)

	// Preserve the default director but set the Host header to the upstream and
	// add a forwarding marker.
	orig := rp.Director
	rp.Director = func(req *http.Request) {
		orig(req)
		req.Host = target.Host
		req.Header.Set("X-Forwarded-By", "rate-limiter-gateway")
	}

	rp.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		fmt.Fprintf(w, `{"error":"upstream unavailable","detail":%q}`, err.Error())
	}
	return rp, nil
}

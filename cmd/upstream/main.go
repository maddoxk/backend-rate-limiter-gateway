// Command upstream is a tiny demo backend the gateway proxies to.
// It echoes the request path and returns a small JSON body quickly so the
// gateway (not the backend) is the bottleneck during load tests.
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"
)

func main() {
	addr := flag.String("addr", ":9000", "listen address")
	flag.Parse()

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"upstream":"demo","path":%q,"ts":%q}`, r.URL.Path, time.Now().UTC().Format(time.RFC3339Nano))
	})

	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Printf("demo upstream listening on %s", *addr)
	log.Fatal(srv.ListenAndServe())
}

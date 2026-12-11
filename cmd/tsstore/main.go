// Command tsstore runs the time-series measurement storage service.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"tsstore/internal/tsstore"
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	dataDir := flag.String("data-dir", envOr("TSSTORE_DATA_DIR", "data"), "directory for WAL, segments and manifests")
	host := flag.String("host", envOr("TSSTORE_HOST", "0.0.0.0"), "listen host")
	portsFlag := flag.String("ports", envOr("TSSTORE_PORTS", "8080,8000"), "comma-separated listen ports")
	portFlag := flag.Int("port", 0, "single listen port (overrides -ports when > 0)")
	flag.Parse()

	var ports []int
	if *portFlag > 0 {
		ports = []int{*portFlag}
	} else {
		for _, ps := range strings.Split(*portsFlag, ",") {
			ps = strings.TrimSpace(ps)
			if ps == "" {
				continue
			}
			n, err := strconv.Atoi(ps)
			if err != nil || n <= 0 || n > 65535 {
				log.Fatalf("invalid port %q", ps)
			}
			ports = append(ports, n)
		}
	}
	if len(ports) == 0 {
		log.Fatalf("no listen ports configured")
	}

	eng, err := tsstore.Open(*dataDir)
	if err != nil {
		log.Fatalf("failed to open store at %s: %v", *dataDir, err)
	}
	srv := tsstore.NewServer(eng)
	handler := srv.Handler()

	var httpServers []*http.Server
	var listeners []net.Listener
	for _, port := range ports {
		ln, err := net.Listen("tcp", fmt.Sprintf("%s:%d", *host, port))
		if err != nil {
			log.Fatalf("listen on %s:%d: %v", *host, port, err)
		}
		listeners = append(listeners, ln)
		hs := &http.Server{
			Handler:              handler,
			ReadHeaderTimeout:    30 * time.Second,
			IdleTimeout:          120 * time.Second,
			MaxHeaderBytes:       1 << 20,
		}
		httpServers = append(httpServers, hs)
		go func(h *http.Server, l net.Listener) {
			log.Printf("tsstore %s listening on http://%s", tsstore.Version, l.Addr().String())
			if err := h.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Fatalf("http server error: %v", err)
			}
		}(hs, ln)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	sig := <-stop
	log.Printf("tsstore: received signal %s, shutting down", sig)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, hs := range httpServers {
		if err := hs.Shutdown(ctx); err != nil {
			log.Printf("tsstore: http shutdown error: %v", err)
		}
	}
	for _, ln := range listeners {
		_ = ln.Close()
	}
	if err := eng.Close(); err != nil {
		log.Printf("tsstore: engine close error: %v", err)
	}
	log.Printf("tsstore: stopped cleanly")
}

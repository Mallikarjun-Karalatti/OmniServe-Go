package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"omniserve/internal/cluster"
)

func parseSeedWorkers(raw string, maxConcurrent int64) ([]cluster.MemberRecord, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	out := make([]cluster.MemberRecord, 0, len(parts))
	for _, p := range parts {
		entry := strings.TrimSpace(p)
		if entry == "" {
			continue
		}
		id, rawURL, ok := strings.Cut(entry, "=")
		if !ok || strings.TrimSpace(id) == "" || strings.TrimSpace(rawURL) == "" {
			return nil, fmt.Errorf("invalid seed worker entry %q (expected id=url)", entry)
		}
		out = append(out, cluster.MemberRecord{
			ID:            strings.TrimSpace(id),
			URL:           strings.TrimSpace(rawURL),
			MaxConcurrent: maxConcurrent,
		})
	}
	return out, nil
}

func newMembershipMux(srv *cluster.HTTPMembershipServer) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"status":  "ok",
			"service": "omniserve-membership",
			"epoch":   srv.Epoch(),
		})
	})
	mux.Handle("/", srv)
	return mux
}

func main() {
	addr := flag.String("addr", ":8090", "Listen address for single-node HTTP membership control plane")
	authToken := flag.String("auth-token", "", "Optional bearer token (falls back to OMNISERVE_MEMBERSHIP_TOKEN)")
	maxWatchers := flag.Int("max-watchers", 128, "Maximum concurrent SSE watch streams")
	keepalive := flag.Duration("keepalive", 15*time.Second, "SSE keepalive comment interval")
	seedWorkers := flag.String("seed-workers", "", "Optional comma-separated id=url initial worker entries")
	seedMaxConcurrent := flag.Int64("seed-max-concurrent", 64, "Default MaxConcurrent for seeded workers")
	shutdownTimeout := flag.Duration("shutdown-timeout", 10*time.Second, "Graceful shutdown timeout")
	flag.Parse()

	token := *authToken
	if token == "" {
		token = os.Getenv("OMNISERVE_MEMBERSHIP_TOKEN")
	}

	store := cluster.NewMemoryMembershipStore()
	if seeds, err := parseSeedWorkers(*seedWorkers, *seedMaxConcurrent); err != nil {
		log.Fatalf("Invalid -seed-workers: %v\n", err)
	} else {
		for _, rec := range seeds {
			if _, err := store.Put(context.Background(), rec); err != nil {
				log.Fatalf("Failed to seed worker %s (%s): %v\n", rec.ID, rec.URL, err)
			}
			log.Printf("Seeded worker %s -> %s (max_concurrent=%d)\n", rec.ID, rec.URL, rec.MaxConcurrent)
		}
	}

	membershipSrv := cluster.NewHTTPMembershipServer(
		store,
		cluster.WithAuthToken(token),
		cluster.WithMaxWatchers(*maxWatchers),
		cluster.WithKeepaliveInterval(*keepalive),
	)

	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	httpSrv := &http.Server{
		Addr:         *addr,
		Handler:      newMembershipMux(membershipSrv),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 0, // SSE /v1/membership/watch streams are long-lived.
		IdleTimeout:  120 * time.Second,
		BaseContext: func(net.Listener) context.Context {
			return rootCtx
		},
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	go func() {
		log.Printf("OmniServe single-node HTTP membership control plane listening on %s (epoch=%s, NOT HA/consensus)\n",
			*addr, membershipSrv.Epoch())
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Membership server failed: %v\n", err)
		}
	}()

	sig := <-sigCh
	log.Printf("Received %s, shutting down membership control plane...\n", sig)
	// Cancel active SSE watch contexts so Shutdown completes promptly.
	rootCancel()
	timeout := *shutdownTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := httpSrv.Shutdown(ctx); err != nil {
		_ = httpSrv.Close()
	}
	signal.Stop(sigCh)
}

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"omniserve/internal/cluster"
	"omniserve/internal/proxy"
	"omniserve/internal/router"
	"omniserve/internal/scheduler"
	"omniserve/internal/telemetry"
)

const defaultShutdownTimeout = 10 * time.Second

func normalizeShutdownTimeout(d time.Duration) time.Duration {
	if d <= 0 {
		return defaultShutdownTimeout
	}
	return d
}

type httpServerStopper interface {
	Shutdown(ctx context.Context) error
	Close() error
}

type batcherStopper interface {
	Shutdown(ctx context.Context) error
}

type clusterStopper interface {
	Stop()
}

type queueCloser interface {
	Close()
}

func newHTTPServer(addr string, handler http.Handler, baseCtx context.Context) *http.Server {
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	return &http.Server{
		Addr:    addr,
		Handler: handler,
		// WriteTimeout is 0 so actively streaming SSE responses are not truncated
		// by a fixed global deadline. Request cancellation and application-level
		// deadlines (ProxyHandler.SetRequestTimeout, ClusterRegistry.SetInferenceTimeout)
		// bound request lifetime instead.
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 0,
		IdleTimeout:  120 * time.Second,
		BaseContext: func(net.Listener) context.Context {
			return baseCtx
		},
	}
}

// gracefulShutdown executes the daemon shutdown sequence using one shared deadline
// across HTTP server shutdown and batcher draining:
//  1. server.Shutdown(ctx); fallback to server.Close() if it fails/times out.
//  2. queue.Close() so late handlers cannot enqueue requests after draining ends.
//  3. batcher.Shutdown(ctx) to drain accepted work or cancel on expiry.
//  4. registry.Stop() to halt background health checks.
//  5. rootCancel() and signal cleanup.
func gracefulShutdown(
	timeout time.Duration,
	srv httpServerStopper,
	q queueCloser,
	batcher batcherStopper,
	reg clusterStopper,
	rootCancel context.CancelFunc,
	stopSignals func(),
) (serverErr error, batcherErr error) {
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), normalizeShutdownTimeout(timeout))
	defer shutdownCancel()

	if srv != nil {
		if err := srv.Shutdown(shutdownCtx); err != nil {
			serverErr = err
			_ = srv.Close()
		}
	}

	if q != nil {
		q.Close()
	}

	if batcher != nil {
		batcherErr = batcher.Shutdown(shutdownCtx)
	}

	if reg != nil {
		reg.Stop()
	}

	if rootCancel != nil {
		rootCancel()
	}
	if stopSignals != nil {
		stopSignals()
	}

	return serverErr, batcherErr
}

func parseWorkerURLs(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	urls := make([]string, 0, len(parts))
	for _, p := range parts {
		u := strings.TrimSpace(p)
		if u == "" {
			continue
		}
		urls = append(urls, u)
	}
	if len(urls) == 0 {
		return nil, fmt.Errorf("no valid worker URLs provided")
	}
	return urls, nil
}

func validateLoopbackAddr(addr string) error {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid -pprof-addr %q: %w", addr, err)
	}
	if portStr == "" {
		return fmt.Errorf("invalid -pprof-addr %q: port is required", addr)
	}
	if port, err := strconv.Atoi(portStr); err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("invalid -pprof-addr %q: invalid port %q", addr, portStr)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("invalid -pprof-addr %q: host must be localhost or a loopback IP", addr)
	}
	return nil
}

func newPprofServer(addr string) (*http.Server, error) {
	if err := validateLoopbackAddr(addr); err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	for _, profile := range []string{"allocs", "block", "goroutine", "heap", "mutex", "threadcreate"} {
		mux.Handle("/debug/pprof/"+profile, pprof.Handler(profile))
	}
	return &http.Server{
		Addr:        addr,
		Handler:     mux,
		ReadTimeout: 15 * time.Second,
		IdleTimeout: 60 * time.Second,
	}, nil
}

func main() {
	port := flag.Int("port", 8081, "Port for OmniServe-Go HTTP gateway (default 8081)")
	pprofAddr := flag.String("pprof-addr", "", "Optional localhost-only pprof listen address (e.g. 127.0.0.1:6060; disabled when empty)")
	maxBatchSize := flag.Int("batch-size", 16, "Maximum dynamic batch size (default 16)")
	batchTimeoutMs := flag.Int("batch-timeout-ms", 10, "Batch timeout window in milliseconds (default 10ms)")
	queueCapacity := flag.Int("queue-capacity", 2048, "Maximum bounded queue capacity before 429 backpressure (default 2048)")
	workerCount := flag.Int("workers", 3, "Number of mock GPU worker nodes when no -worker-urls or -membership-url is set (default 3)")
	workerURLsFlag := flag.String("worker-urls", "", "Comma-separated real HTTP/SSE worker URLs (e.g. http://worker-1:9001,http://worker-2:9002)")
	workerMaxConcurrent := flag.Int64("worker-max-concurrent", 64, "Per-worker MaxConcurrent limit for -worker-urls mode (default 64)")
	membershipURL := flag.String("membership-url", "", "Optional HTTP membership control-plane URL (e.g. http://membership:8090)")
	membershipToken := flag.String("membership-token", "", "Optional bearer token for -membership-url (falls back to OMNISERVE_MEMBERSHIP_TOKEN)")
	requestTimeout := flag.Duration("request-timeout", 0, "Optional per-request gateway timeout (0 = disabled)")
	inferenceTimeout := flag.Duration("inference-timeout", 30*time.Second, "Per-attempt upstream inference timeout (default 30s)")
	maxInFlight := flag.Int("max-inflight", 0, "Optional gateway-wide admission limit (0 = disabled)")
	maxAttempts := flag.Int("max-attempts", 1, "Maximum upstream attempts including initial request (1 = retries disabled)")
	shutdownTimeout := flag.Duration("shutdown-timeout", defaultShutdownTimeout, "Graceful shutdown timeout (default 10s)")
	flag.Parse()

	effectiveShutdownTimeout := normalizeShutdownTimeout(*shutdownTimeout)
	if *shutdownTimeout <= 0 {
		log.Printf("Invalid -shutdown-timeout %v; using default %v\n", *shutdownTimeout, effectiveShutdownTimeout)
	}

	token := *membershipToken
	if token == "" {
		token = os.Getenv("OMNISERVE_MEMBERSHIP_TOKEN")
	}

	log.Println("=================================================================")
	log.Println("   OmniServe-Go : Intelligent Continuous Batching LLM Gateway   ")
	log.Println("=================================================================")
	log.Printf("Listening Address   : http://0.0.0.0:%d\n", *port)
	log.Printf("Max Batch Size      : %d\n", *maxBatchSize)
	log.Printf("Batch Timeout       : %d ms\n", *batchTimeoutMs)
	log.Printf("Max Queue Capacity  : %d requests (HTTP 429 on overflow)\n", *queueCapacity)
	log.Printf("Routing Strategy    : Prefix-Aware Consistent Hash Ring (KV-cache affinity)\n")

	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	// 1. Initialize telemetry metrics collector
	metricsCollector := telemetry.NewMetricsCollector()

	// 2. Initialize prefix consistent hash ring
	hashRing := router.NewHashRing(64)

	// 3. Initialize cluster registry and configure timeouts / retries
	clusterReg := cluster.NewClusterRegistry(hashRing, metricsCollector)
	if *inferenceTimeout > 0 {
		clusterReg.SetInferenceTimeout(*inferenceTimeout)
	}
	if *maxAttempts > 1 {
		policy := cluster.DefaultRetryPolicy()
		policy.MaxAttempts = *maxAttempts
		clusterReg.SetRetryPolicy(policy)
		log.Printf("Retry Policy        : enabled (max_attempts=%d)\n", *maxAttempts)
	}

	switch {
	case strings.TrimSpace(*membershipURL) != "":
		var opts []cluster.HTTPMembershipStoreOption
		if token != "" {
			opts = append(opts, cluster.WithClientAuthToken(token))
		}
		store := cluster.NewHTTPMembershipStore(*membershipURL, opts...)
		if err := clusterReg.StartMembershipSync(rootCtx, store); err != nil {
			log.Fatalf("Failed to start membership sync against %s: %v\n", *membershipURL, err)
		}
		log.Printf("Cluster Mode        : HTTP membership sync (%s)\n", *membershipURL)
	case strings.TrimSpace(*workerURLsFlag) != "":
		urls, err := parseWorkerURLs(*workerURLsFlag)
		if err != nil {
			log.Fatalf("Invalid -worker-urls: %v\n", err)
		}
		for i, u := range urls {
			worker := cluster.NewWorkerNode(fmt.Sprintf("Worker-%d", i+1), u, *workerMaxConcurrent, false)
			if err := clusterReg.TryRegisterWorker(worker); err != nil {
				log.Fatalf("Invalid worker %d (%s): %v\n", i+1, u, err)
			}
		}
		log.Printf("Cluster Mode        : static HTTP workers (%d)\n", len(urls))
	default:
		clusterReg.InitializeMockCluster(*workerCount)
		log.Printf("Cluster Mode        : %d internal mock workers (Worker-1 .. Worker-%d)\n", *workerCount, *workerCount)
	}
	clusterReg.StartHealthChecks(rootCtx)

	// 4. Initialize bounded queue with backpressure
	taskQueue := scheduler.NewBoundedQueue(*queueCapacity, metricsCollector)

	// 5. Initialize continuous dynamic batcher
	batchConfig := scheduler.BatchConfig{
		MaxBatchSize: *maxBatchSize,
		BatchTimeout: time.Duration(*batchTimeoutMs) * time.Millisecond,
	}
	dynamicBatcher := scheduler.NewDynamicBatcher(
		taskQueue,
		batchConfig,
		clusterReg.ExecuteBatch,
		metricsCollector,
	)
	dynamicBatcher.Start(rootCtx)

	// 6. Setup HTTP proxy handler
	proxyHandler := proxy.NewProxyHandler(taskQueue, clusterReg, metricsCollector, dynamicBatcher)
	if *requestTimeout > 0 {
		proxyHandler.SetRequestTimeout(*requestTimeout)
	}
	if *maxInFlight > 0 {
		proxyHandler.SetMaxInFlightRequests(*maxInFlight)
	}
	mux := http.NewServeMux()
	proxyHandler.RegisterRoutes(mux)

	var pprofServer *http.Server
	if strings.TrimSpace(*pprofAddr) != "" {
		srv, err := newPprofServer(strings.TrimSpace(*pprofAddr))
		if err != nil {
			log.Fatalf("%v\n", err)
		}
		pprofServer = srv
		go func() {
			log.Printf("OmniServe-Go pprof server listening on http://%s/debug/pprof/\n", pprofServer.Addr)
			if err := pprofServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("pprof server stopped with error: %v\n", err)
			}
		}()
	}

	server := newHTTPServer(fmt.Sprintf(":%d", *port), proxy.WithCORS(mux), rootCtx)

	// Channel to catch interrupt signals for graceful termination
	shutdownCh := make(chan os.Signal, 1)
	signal.Notify(shutdownCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(shutdownCh)

	go func() {
		log.Printf("OmniServe-Go ready to accept traffic on :%d\n", *port)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server startup failed: %v\n", err)
		}
	}()

	// Wait for shutdown signal
	sig := <-shutdownCh
	log.Printf("Received signal %s. Commencing graceful shutdown (timeout=%v)...\n", sig, effectiveShutdownTimeout)

	serverErr, batcherErr := gracefulShutdown(
		effectiveShutdownTimeout,
		server,
		taskQueue,
		dynamicBatcher,
		clusterReg,
		rootCancel,
		func() { signal.Stop(shutdownCh) },
	)
	if serverErr != nil {
		log.Printf("Server shutdown error (forced close invoked): %v\n", serverErr)
	}
	if batcherErr != nil {
		log.Printf("Batcher shutdown error: %v\n", batcherErr)
	}
	if pprofServer != nil {
		pprofCtx, pprofCancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := pprofServer.Shutdown(pprofCtx); err != nil {
			_ = pprofServer.Close()
		}
		pprofCancel()
	}

	log.Println("OmniServe-Go shutdown complete. Goodbye!")
}

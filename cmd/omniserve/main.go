package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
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

func main() {
	port := flag.Int("port", 8081, "Port for OmniServe-Go HTTP gateway (default 8081)")
	maxBatchSize := flag.Int("batch-size", 16, "Maximum dynamic batch size (default 16)")
	batchTimeoutMs := flag.Int("batch-timeout-ms", 10, "Batch timeout window in milliseconds (default 10ms)")
	queueCapacity := flag.Int("queue-capacity", 2048, "Maximum bounded queue capacity before 429 backpressure (default 2048)")
	workerCount := flag.Int("workers", 3, "Number of mock GPU worker nodes (default 3)")
	shutdownTimeout := flag.Duration("shutdown-timeout", defaultShutdownTimeout, "Graceful shutdown timeout (default 10s)")
	flag.Parse()

	effectiveShutdownTimeout := normalizeShutdownTimeout(*shutdownTimeout)
	if *shutdownTimeout <= 0 {
		log.Printf("Invalid -shutdown-timeout %v; using default %v\n", *shutdownTimeout, effectiveShutdownTimeout)
	}

	log.Println("=================================================================")
	log.Println("   OmniServe-Go : Intelligent Continuous Batching LLM Gateway   ")
	log.Println("=================================================================")
	log.Printf("Listening Address   : http://0.0.0.0:%d\n", *port)
	log.Printf("Max Batch Size      : %d\n", *maxBatchSize)
	log.Printf("Batch Timeout       : %d ms\n", *batchTimeoutMs)
	log.Printf("Max Queue Capacity  : %d requests (HTTP 429 on overflow)\n", *queueCapacity)
	log.Printf("Mock Worker Nodes   : %d (Worker-1 .. Worker-%d)\n", *workerCount, *workerCount)
	log.Printf("Routing Strategy    : Prefix-Aware Consistent Hash Ring (KV-cache affinity)\n")

	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	// 1. Initialize telemetry metrics collector
	metricsCollector := telemetry.NewMetricsCollector()

	// 2. Initialize prefix consistent hash ring
	hashRing := router.NewHashRing(64)

	// 3. Initialize cluster registry and mock workers
	clusterReg := cluster.NewClusterRegistry(hashRing, metricsCollector)
	clusterReg.InitializeMockCluster(*workerCount)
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
	mux := http.NewServeMux()
	proxyHandler.RegisterRoutes(mux)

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

	log.Println("OmniServe-Go shutdown complete. Goodbye!")
}

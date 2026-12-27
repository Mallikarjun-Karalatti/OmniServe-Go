package cluster

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"omniserve/internal/router"
	"omniserve/internal/scheduler"
	"omniserve/internal/telemetry"
)

var (
	ErrNoAvailableWorkers = errors.New("no healthy inference workers available in cluster")
	ErrWorkerNotFound     = errors.New("worker not found")
	ErrNilResponseChan    = errors.New("request response channel is nil")
)

type healthState int

const (
	healthIdle healthState = iota
	healthRunning
	healthStopping
	healthStopped
)

// ClusterRegistry manages all registered inference backends and background health checks.
type ClusterRegistry struct {
	mu         sync.RWMutex
	workers    map[string]*WorkerNode
	workerList []*WorkerNode
	ring       *router.HashRing
	metrics    *telemetry.MetricsCollector
	httpClient *http.Client

	roundRobinIdx uint64

	// Health-check lifecycle fields guarded by healthMu. Never hold healthMu and mu together.
	healthInterval time.Duration
	healthMu       sync.Mutex
	healthState    healthState
	healthCancel   context.CancelFunc
	healthDone     chan struct{}
	healthWG       sync.WaitGroup
}

// NewClusterRegistry creates a new cluster manager.
func NewClusterRegistry(ring *router.HashRing, metrics *telemetry.MetricsCollector) *ClusterRegistry {
	cr := &ClusterRegistry{
		workers:    make(map[string]*WorkerNode),
		workerList: make([]*WorkerNode, 0),
		ring:       ring,
		metrics:    metrics,
		httpClient: &http.Client{
			Timeout: 1500 * time.Millisecond,
		},
		healthInterval: 2 * time.Second,
		healthState:    healthIdle,
		healthDone:     make(chan struct{}),
	}
	return cr
}

// RegisterWorker adds a worker node to the registry and updates the hash ring.
func (c *ClusterRegistry) RegisterWorker(w *WorkerNode) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.workers[w.WorkerID] = w
	c.workerList = append(c.workerList, w)
	c.ring.AddWorker(w.WorkerID)
}

// UnregisterWorker removes a worker node and updates the hash ring.
func (c *ClusterRegistry) UnregisterWorker(workerID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.workers, workerID)
	newList := make([]*WorkerNode, 0, len(c.workerList)-1)
	for _, w := range c.workerList {
		if w.WorkerID != workerID {
			newList = append(newList, w)
		}
	}
	c.workerList = newList
	c.ring.RemoveWorker(workerID)
}

// GetWorker retrieves a worker by ID.
func (c *ClusterRegistry) GetWorker(id string) (*WorkerNode, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	w, exists := c.workers[id]
	return w, exists
}

// GetAllWorkers returns all registered worker nodes.
func (c *ClusterRegistry) GetAllWorkers() []*WorkerNode {
	c.mu.RLock()
	defer c.mu.RUnlock()
	res := make([]*WorkerNode, len(c.workerList))
	copy(res, c.workerList)
	return res
}

// Snapshots returns worker snapshots for telemetry and APIs.
func (c *ClusterRegistry) Snapshots() []telemetry.WorkerSnapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()

	res := make([]telemetry.WorkerSnapshot, 0, len(c.workerList))
	for _, w := range c.workerList {
		res = append(res, w.Snapshot())
	}
	return res
}

// SelectWorker selects a worker based on strategy and prefix hash.
func (c *ClusterRegistry) SelectWorker(prefixHash uint64, strategy string) (*WorkerNode, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if len(c.workerList) == 0 {
		return nil, ErrNoAvailableWorkers
	}

	healthyFilter := func(workerID string) bool {
		if w, ok := c.workers[workerID]; ok {
			return w.Breaker.IsAvailable()
		}
		return false
	}

	switch strategy {
	case "random":
		healthyWorkers := make([]*WorkerNode, 0, len(c.workerList))
		for _, w := range c.workerList {
			if w.Breaker.IsAvailable() {
				healthyWorkers = append(healthyWorkers, w)
			}
		}
		if len(healthyWorkers) == 0 {
			return nil, ErrNoAvailableWorkers
		}
		return healthyWorkers[rand.Intn(len(healthyWorkers))], nil

	case "round-robin":
		healthyWorkers := make([]*WorkerNode, 0, len(c.workerList))
		for _, w := range c.workerList {
			if w.Breaker.IsAvailable() {
				healthyWorkers = append(healthyWorkers, w)
			}
		}
		if len(healthyWorkers) == 0 {
			return nil, ErrNoAvailableWorkers
		}
		idx := atomic.AddUint64(&c.roundRobinIdx, 1) % uint64(len(healthyWorkers))
		return healthyWorkers[idx], nil

	default: // "prefix-hash" (default KV-cache affinity routing)
		workerID, err := c.ring.GetWorker(prefixHash, healthyFilter)
		if err != nil {
			return nil, err
		}
		w, ok := c.workers[workerID]
		if !ok {
			return nil, ErrWorkerNotFound
		}
		return w, nil
	}
}

// StartHealthChecks starts the background health check loop (ping every 2s by default).
// StartHealthChecks is idempotent while running and a no-op once Stop has been called
// or after the health-check loop has started and exited on parent cancellation.
func (c *ClusterRegistry) StartHealthChecks(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}

	c.healthMu.Lock()
	if c.healthState != healthIdle {
		c.healthMu.Unlock()
		return
	}

	interval := c.healthInterval
	if interval <= 0 {
		interval = 2 * time.Second
	}

	healthCtx, healthCancel := context.WithCancel(ctx)
	c.healthCancel = healthCancel
	c.healthState = healthRunning
	c.healthWG.Add(1)
	c.healthMu.Unlock()

	go func(hctx context.Context, iv time.Duration, cancel context.CancelFunc) {
		defer c.healthWG.Done()
		defer cancel()

		ticker := time.NewTicker(iv)
		defer ticker.Stop()

		for {
			select {
			case <-hctx.Done():
				return
			case <-ticker.C:
				c.pingAllWorkers(hctx)
			}
		}
	}(healthCtx, interval, healthCancel)
}

// Stop terminally stops the background health check loop and cancels any in-flight
// worker ping. Stop is safe for concurrent and repeated calls: every caller blocks
// until shutdown is complete.
func (c *ClusterRegistry) Stop() {
	c.healthMu.Lock()
	switch c.healthState {
	case healthIdle:
		c.healthState = healthStopped
		close(c.healthDone)
		c.healthMu.Unlock()
		return
	case healthRunning:
		c.healthState = healthStopping
		cancel := c.healthCancel
		c.healthMu.Unlock()
		cancel()
	case healthStopping, healthStopped:
		done := c.healthDone
		c.healthMu.Unlock()
		<-done
		return
	}

	c.healthWG.Wait()

	c.healthMu.Lock()
	c.healthState = healthStopped
	close(c.healthDone)
	c.healthMu.Unlock()
}

func (c *ClusterRegistry) pingAllWorkers(ctx context.Context) {
	c.mu.RLock()
	workers := make([]*WorkerNode, len(c.workerList))
	copy(workers, c.workerList)
	c.mu.RUnlock()

	for _, w := range workers {
		if ctx.Err() != nil {
			return
		}
		pingCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
		_ = w.Ping(pingCtx, c.httpClient)
		cancel()
	}
}

// ToggleWorkerFailure allows simulating node outages or recovery from API / Web UI.
func (c *ClusterRegistry) ToggleWorkerFailure(workerID string, fail bool) error {
	w, exists := c.GetWorker(workerID)
	if !exists {
		return ErrWorkerNotFound
	}
	w.SetSimulatedFailure(fail)
	return nil
}

// InitializeMockCluster creates N local mock worker backends.
func (c *ClusterRegistry) InitializeMockCluster(count int) {
	if count <= 0 {
		count = 3
	}
	for i := 1; i <= count; i++ {
		workerID := fmt.Sprintf("Worker-%d", i)
		url := fmt.Sprintf("http://127.0.0.1:900%d", i)
		worker := NewWorkerNode(workerID, url, 512, true)
		c.RegisterWorker(worker)
	}
}

// ExecuteBatch dispatches a dynamic batch across designated workers with concurrent streaming.
func (c *ClusterRegistry) ExecuteBatch(ctx context.Context, batch []*scheduler.Request) error {
	var wg sync.WaitGroup

	for _, req := range batch {
		wg.Add(1)
		go func(r *scheduler.Request) {
			defer wg.Done()
			c.ExecuteRequest(ctx, r)
		}(req)
	}

	wg.Wait()
	return nil
}

// composeExecutionContext derives a per-request context from reqCtx (preserving its
// values) that is also cancelled if batchCtx is cancelled. Nil contexts normalize
// to context.Background(). Callers must invoke the returned cleanup function.
func composeExecutionContext(batchCtx, reqCtx context.Context) (context.Context, func()) {
	if batchCtx == nil {
		batchCtx = context.Background()
	}
	if reqCtx == nil {
		reqCtx = context.Background()
	}

	execCtx, cancel := context.WithCancel(reqCtx)
	stopBatchWatch := context.AfterFunc(batchCtx, cancel)
	return execCtx, func() {
		stopBatchWatch()
		cancel()
	}
}

func waitWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// ExecuteRequest executes a single request on an assigned worker node.
// ExecuteRequest is the sole owner of terminal response-channel completion
// and per-request / per-worker active-count cleanup for the request.
func (c *ClusterRegistry) ExecuteRequest(ctx context.Context, req *scheduler.Request) {
	if req == nil {
		return
	}

	if req.ResponseChan == nil {
		if c.metrics != nil {
			c.metrics.DecActiveRequests(false)
		}
		return
	}

	execCtx, cleanupCtx := composeExecutionContext(ctx, req.Context)
	defer cleanupCtx()

	startTime := time.Now()

	// Select worker based on prefix hash and strategy
	strategy := req.RoutingStrategy
	if strategy == "" {
		strategy = "prefix-hash"
	}

	worker, err := c.SelectWorker(req.PrefixHash, strategy)
	if err != nil {
		if c.metrics != nil {
			c.metrics.DecActiveRequests(false)
		}
		req.CompleteWithError(err)
		return
	}

	req.WorkerID = worker.WorkerID
	worker.IncActive()

	var execErr error
	defer func() {
		switch {
		case execErr == nil:
			latencyMs := float64(time.Since(startTime).Milliseconds())
			worker.DecActiveWithOutcome(latencyMs, OutcomeSuccess)
			if c.metrics != nil {
				c.metrics.DecActiveRequests(true)
			}
			req.CloseResponse()
		case errors.Is(execErr, context.Canceled), errors.Is(execErr, context.DeadlineExceeded):
			worker.DecActiveWithOutcome(0, OutcomeCancelled)
			if c.metrics != nil {
				c.metrics.DecActiveRequests(false)
			}
			req.CloseResponse()
		default:
			worker.DecActiveWithOutcome(0, OutcomeFailure)
			if c.metrics != nil {
				c.metrics.DecActiveRequests(false)
			}
			req.CompleteWithError(execErr)
		}
	}()

	// KV-Cache Affinity Hit Check
	isKVHit := worker.CheckKVCache(req.PrefixHash)
	if isKVHit {
		worker.RecordKVHit()
		if c.metrics != nil {
			c.metrics.RecordKVCacheHit(true)
		}
	} else {
		worker.StoreKVCache(req.PrefixHash)
		if c.metrics != nil {
			c.metrics.RecordKVCacheHit(false)
		}
	}

	// If mock worker, simulate realistic LLM token generation
	if worker.IsMock {
		execErr = c.simulateMockInference(execCtx, worker, req, startTime, isKVHit)
		return
	}

	// Otherwise, real HTTP upstream forwarding to vLLM/Ollama
	execErr = c.forwardRealInference(execCtx, worker, req, startTime, isKVHit)
}

// simulateMockInference simulates high-throughput streaming with KV-cache TTFT acceleration.
// It never closes req.ResponseChan and never decrements active-request counters;
// ExecuteRequest owns terminal completion and accounting.
func (c *ClusterRegistry) simulateMockInference(
	ctx context.Context,
	worker *WorkerNode,
	req *scheduler.Request,
	startTime time.Time,
	isKVHit bool,
) error {
	if req == nil || req.ResponseChan == nil {
		return ErrNilResponseChan
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Simulate failure if worker is tripped or simulated dead
	if worker.IsSimulatedFailure() || !worker.Breaker.IsAvailable() {
		return fmt.Errorf("worker %s circuit breaker open / unavailable", worker.WorkerID)
	}

	// Base TTFT: 15-25ms. If KV cache hit, accelerated to 3-8ms!
	baseTTFT := 18 * time.Millisecond
	if isKVHit {
		baseTTFT = 5 * time.Millisecond
	}

	// Jitter: +/- 2ms
	jitter := time.Duration(rand.Intn(4)-2) * time.Millisecond
	ttftDelay := baseTTFT + jitter
	if ttftDelay < 2*time.Millisecond {
		ttftDelay = 2 * time.Millisecond
	}

	if err := waitWithContext(ctx, ttftDelay); err != nil {
		return err
	}

	ttftDuration := time.Since(startTime)
	if c.metrics != nil {
		c.metrics.RecordTTFT(ttftDuration)
	}

	// Token sequence to stream
	tokenWords := []string{
		" OmniServe-Go", " dynamic", " batching", " processed", " this", " token",
		" stream", " with", " sub-millisecond", " latency", " and", " KV-cache",
		" affinity", " routing.", " Ready", " for", " high", " throughput",
		" inference", " workloads.",
	}

	maxTokens := req.MaxTokens
	if maxTokens <= 0 || maxTokens > len(tokenWords) {
		maxTokens = len(tokenWords)
	}

	tokenInterval := 10 * time.Millisecond // ~100 tokens/sec

	for i := 0; i < maxTokens; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		isLast := (i == maxTokens-1)
		chunk := scheduler.StreamChunk{
			ID:          req.ID,
			Content:     tokenWords[i%len(tokenWords)],
			IsLast:      isLast,
			TokenIndex:  i + 1,
			WorkerID:    worker.WorkerID,
			TTFT:        ttftDuration,
			KVCacheHit:  isKVHit,
			TotalTokens: maxTokens,
		}

		select {
		case req.ResponseChan <- chunk:
			if c.metrics != nil {
				c.metrics.AddTokens(1)
			}
		case <-ctx.Done():
			return ctx.Err()
		}

		if !isLast {
			if err := waitWithContext(ctx, tokenInterval); err != nil {
				return err
			}
		}
	}

	return nil
}

// forwardRealInference forwards the request to an external vLLM or Ollama instance.
// It currently delegates to mock fallback and never closes req.ResponseChan.
func (c *ClusterRegistry) forwardRealInference(
	ctx context.Context,
	worker *WorkerNode,
	req *scheduler.Request,
	startTime time.Time,
	isKVHit bool,
) error {
	// Fallback to mock behavior if real connection fails or for tests
	return c.simulateMockInference(ctx, worker, req, startTime, isKVHit)
}

package cluster

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"mime"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"omniserve/internal/router"
	"omniserve/internal/scheduler"
	"omniserve/internal/telemetry"
)

const (
	defaultInferenceTimeout   = 30 * time.Second
	maxUpstreamResponseBytes  = 16 << 20 // 16 MiB
	maxUpstreamErrorBodyBytes = 4 << 10  // 4 KiB
	maxUpstreamErrMsgBytes    = 512
	maxSSEEventBytes          = 1 << 20 // 1 MiB per SSE line and accumulated event
)

var (
	ErrNoAvailableWorkers        = errors.New("no healthy inference workers available in cluster")
	ErrWorkerNotFound            = errors.New("worker not found")
	ErrNilResponseChan           = errors.New("request response channel is nil")
	ErrMalformedUpstreamResponse = errors.New("malformed upstream chat completion response")
	ErrUpstreamResponseTooLarge  = errors.New("upstream response exceeded maximum allowed size")
	ErrMalformedSSE              = errors.New("malformed upstream SSE event")
	ErrIncompleteUpstreamSSE     = errors.New("upstream SSE stream ended before [DONE]")
	ErrUnexpectedContentType     = errors.New("unexpected upstream content type")
)

// UpstreamError represents an HTTP error status returned by an inference worker.
type UpstreamError struct {
	StatusCode int
	Message    string
}

func (e *UpstreamError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("upstream returned status %d: %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("upstream returned status %d", e.StatusCode)
}

func isClientUpstreamError(err error) bool {
	var upstreamErr *UpstreamError
	if !errors.As(err, &upstreamErr) {
		return false
	}
	code := upstreamErr.StatusCode
	if code < 400 || code >= 500 {
		return false
	}
	// 408 (Request Timeout) and 429 (Too Many Requests) indicate worker-side
	// timeout/capacity issues and must still count as breaker failures.
	return code != http.StatusRequestTimeout && code != http.StatusTooManyRequests
}

type healthState int

const (
	healthIdle healthState = iota
	healthRunning
	healthStopping
	healthStopped
)

// ClusterRegistry manages all registered inference backends and background health checks.
type ClusterRegistry struct {
	mu               sync.RWMutex
	workers          map[string]*WorkerNode
	workerList       []*WorkerNode
	ring             *router.HashRing
	metrics          *telemetry.MetricsCollector
	httpClient       *http.Client // Health checks only.
	inferenceClient  *http.Client // Inference forwarding (no total Timeout; per-call context timeout).
	inferenceTimeout atomic.Int64 // Per-request inference timeout in nanoseconds.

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
	var infTransport http.RoundTripper
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		cloned := base.Clone()
		cloned.MaxIdleConnsPerHost = 64
		cloned.IdleConnTimeout = 90 * time.Second
		infTransport = cloned
	}

	cr := &ClusterRegistry{
		workers:    make(map[string]*WorkerNode),
		workerList: make([]*WorkerNode, 0),
		ring:       ring,
		metrics:    metrics,
		httpClient: &http.Client{
			Timeout: 1500 * time.Millisecond,
		},
		inferenceClient: &http.Client{
			Transport: infTransport,
			// Timeout stays 0 so per-request context deadlines control cancellation
			// and future SSE streams are not truncated by a total client timeout.
		},
		healthInterval: 2 * time.Second,
		healthState:    healthIdle,
		healthDone:     make(chan struct{}),
	}
	cr.inferenceTimeout.Store(int64(defaultInferenceTimeout))
	return cr
}

// SetInferenceTimeout configures the per-request timeout used for real upstream
// inference calls. Non-positive values are ignored.
func (c *ClusterRegistry) SetInferenceTimeout(d time.Duration) {
	if d <= 0 {
		return
	}
	c.inferenceTimeout.Store(int64(d))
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

	// Short-circuit expired/cancelled requests before worker selection, active-slot
	// accounting, or KV-cache mutation.
	if execCtx.Err() != nil {
		if c.metrics != nil {
			c.metrics.DecActiveRequests(false)
		}
		req.CloseResponse()
		return
	}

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
		case execCtx.Err() != nil:
			// Caller/batch cancellation or caller deadline.
			worker.DecActiveWithOutcome(0, OutcomeCancelled)
			if c.metrics != nil {
				c.metrics.DecActiveRequests(false)
			}
			req.CloseResponse()
		case isClientUpstreamError(execErr):
			// Ordinary upstream 4xx (excluding 408/429) must not degrade a healthy worker.
			worker.DecActiveWithOutcome(0, OutcomeClientError)
			if c.metrics != nil {
				c.metrics.DecActiveRequests(false)
			}
			req.CompleteWithError(execErr)
		default:
			// Backend failure: 5xx, 408, 429, transport error, malformed/oversized body,
			// or registry inference timeout while caller context is still live.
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

type upstreamChatCompletionRequest struct {
	Model       string                  `json:"model,omitempty"`
	Messages    []scheduler.ChatMessage `json:"messages"`
	Stream      bool                    `json:"stream"`
	MaxTokens   int                     `json:"max_tokens,omitempty"`
	Temperature float64                 `json:"temperature,omitempty"`
}

type upstreamChatCompletionResponse struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Index   int                   `json:"index"`
		Message scheduler.ChatMessage `json:"message"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		TotalTokens      int `json:"total_tokens"`
	} `json:"usage"`
}

func readBoundedBody(r io.Reader, limit int64) ([]byte, error) {
	if r == nil {
		return nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, ErrUpstreamResponseTooLarge
	}
	return data, nil
}

func extractUpstreamErrorMessage(statusCode int, body []byte) string {
	var envelope struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if len(body) > 0 && json.Unmarshal(body, &envelope) == nil && strings.TrimSpace(envelope.Error.Message) != "" {
		return strings.TrimSpace(envelope.Error.Message)
	}
	trimmed := strings.TrimSpace(string(body))
	if trimmed != "" {
		if len(trimmed) > maxUpstreamErrMsgBytes {
			trimmed = trimmed[:maxUpstreamErrMsgBytes]
		}
		return trimmed
	}
	return http.StatusText(statusCode)
}

func buildUpstreamMessages(req *scheduler.Request) []scheduler.ChatMessage {
	if len(req.Messages) > 0 {
		return req.Messages
	}
	content := req.RawPrompt
	if content == "" {
		content = req.Prompt
	}
	return []scheduler.ChatMessage{{Role: "user", Content: content}}
}

type upstreamStreamEvent struct {
	Error *struct {
		Message string `json:"message"`
	} `json:"error,omitempty"`
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices"`
}

func (c *ClusterRegistry) readUpstreamError(resp *http.Response) *UpstreamError {
	errBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamErrorBodyBytes+1))
	truncated := len(errBody) > maxUpstreamErrorBodyBytes
	if truncated {
		errBody = errBody[:maxUpstreamErrorBodyBytes]
	}
	msg := extractUpstreamErrorMessage(resp.StatusCode, errBody)
	if truncated {
		msg += " (error body truncated)"
	}
	return &UpstreamError{
		StatusCode: resp.StatusCode,
		Message:    msg,
	}
}

func (c *ClusterRegistry) doUpstreamRequest(
	ctx context.Context,
	worker *WorkerNode,
	req *scheduler.Request,
	stream bool,
	accept string,
) (context.Context, context.CancelFunc, *http.Response, error) {
	timeout := time.Duration(c.inferenceTimeout.Load())
	if timeout <= 0 {
		timeout = defaultInferenceTimeout
	}
	callCtx, cancelCall := context.WithTimeout(ctx, timeout)

	payload := upstreamChatCompletionRequest{
		Model:       req.Model,
		Messages:    buildUpstreamMessages(req),
		Stream:      stream,
		MaxTokens:   req.MaxTokens,
		Temperature: req.Temperature,
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		cancelCall()
		return nil, nil, nil, fmt.Errorf("marshal upstream request: %w", err)
	}

	endpoint := strings.TrimRight(worker.URL, "/") + "/v1/chat/completions"
	httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		cancelCall()
		return nil, nil, nil, fmt.Errorf("build upstream request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", accept)

	client := c.inferenceClient
	if client == nil {
		client = http.DefaultClient
	}

	resp, err := client.Do(httpReq)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		cancelCall()
		return nil, nil, nil, err
	}
	return callCtx, cancelCall, resp, nil
}

// forwardRealInference performs an OpenAI-compatible HTTP request (non-streaming
// JSON or SSE streaming) to the selected worker backend. It never falls back to
// mock inference and never closes req.ResponseChan (ExecuteRequest owns completion).
func (c *ClusterRegistry) forwardRealInference(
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
	if worker.IsSimulatedFailure() || !worker.Breaker.IsAvailable() {
		return fmt.Errorf("worker %s circuit breaker open / unavailable", worker.WorkerID)
	}
	if req.Stream {
		return c.forwardRealStream(ctx, worker, req, startTime, isKVHit)
	}
	return c.forwardRealNonStreaming(ctx, worker, req, startTime, isKVHit)
}

func (c *ClusterRegistry) forwardRealNonStreaming(
	ctx context.Context,
	worker *WorkerNode,
	req *scheduler.Request,
	startTime time.Time,
	isKVHit bool,
) error {
	callCtx, cancelCall, resp, err := c.doUpstreamRequest(ctx, worker, req, false, "application/json")
	if err != nil {
		return err
	}
	defer cancelCall()
	defer func() {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
	}()

	// Handle non-2xx before full-body reading so oversized error responses
	// preserve their upstream HTTP status and breaker classification without
	// allocating up to maxUpstreamResponseBytes.
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return c.readUpstreamError(resp)
	}

	respBody, err := readBoundedBody(resp.Body, maxUpstreamResponseBytes)
	if err != nil {
		if errors.Is(err, ErrUpstreamResponseTooLarge) {
			return fmt.Errorf("%w (limit %d bytes)", err, maxUpstreamResponseBytes)
		}
		return fmt.Errorf("read upstream response: %w", err)
	}

	var parsed upstreamChatCompletionResponse
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return fmt.Errorf("%w: %v", ErrMalformedUpstreamResponse, err)
	}
	if len(parsed.Choices) == 0 {
		return fmt.Errorf("%w: empty choices", ErrMalformedUpstreamResponse)
	}

	ttftDuration := time.Since(startTime)
	if c.metrics != nil {
		c.metrics.RecordTTFT(ttftDuration)
		if parsed.Usage.CompletionTokens > 0 {
			c.metrics.AddTokens(int64(parsed.Usage.CompletionTokens))
		}
	}

	totalTokens := parsed.Usage.CompletionTokens
	if totalTokens == 0 {
		totalTokens = parsed.Usage.TotalTokens
	}

	chunk := scheduler.StreamChunk{
		ID:          req.ID,
		Content:     parsed.Choices[0].Message.Content,
		IsLast:      true,
		TokenIndex:  1,
		WorkerID:    worker.WorkerID,
		TTFT:        ttftDuration,
		KVCacheHit:  isKVHit,
		TotalTokens: totalTokens,
	}

	select {
	case req.ResponseChan <- chunk:
		return nil
	case <-callCtx.Done():
		return callCtx.Err()
	}
}

func trimSSELineEnding(s string) string {
	s = strings.TrimSuffix(s, "\n")
	s = strings.TrimSuffix(s, "\r")
	return s
}

// readBoundedSSELine reads one LF- or CRLF-terminated line without exceeding
// maxBytes (excluding line terminator). On EOF with remaining bytes it returns
// (line, io.EOF); on EOF with no bytes it returns ("", io.EOF).
func readBoundedSSELine(br *bufio.Reader, maxBytes int) (string, error) {
	var buf []byte
	for {
		frag, err := br.ReadSlice('\n')
		if len(frag) > 0 {
			if len(buf)+len(frag) > maxBytes+2 {
				return "", fmt.Errorf("%w: SSE line exceeded %d bytes", ErrUpstreamResponseTooLarge, maxBytes)
			}
			buf = append(buf, frag...)
		}
		if err == nil {
			line := trimSSELineEnding(string(buf))
			if len(line) > maxBytes {
				return "", fmt.Errorf("%w: SSE line exceeded %d bytes", ErrUpstreamResponseTooLarge, maxBytes)
			}
			return line, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			line := trimSSELineEnding(string(buf))
			if len(line) > maxBytes {
				return "", fmt.Errorf("%w: SSE line exceeded %d bytes", ErrUpstreamResponseTooLarge, maxBytes)
			}
			return line, io.EOF
		}
		return "", err
	}
}

func (c *ClusterRegistry) forwardRealStream(
	ctx context.Context,
	worker *WorkerNode,
	req *scheduler.Request,
	startTime time.Time,
	isKVHit bool,
) error {
	callCtx, cancelCall, resp, err := c.doUpstreamRequest(ctx, worker, req, true, "text/event-stream")
	if err != nil {
		return err
	}
	defer cancelCall()
	defer func() {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return c.readUpstreamError(resp)
	}

	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mediaType != "text/event-stream" {
		return fmt.Errorf("%w: got %q, want text/event-stream", ErrUnexpectedContentType, resp.Header.Get("Content-Type"))
	}

	if resp.Body == nil {
		return ErrIncompleteUpstreamSSE
	}

	br := bufio.NewReader(resp.Body)
	var (
		dataLines    []string
		eventBytes   int
		eventType    string
		tokenCount   int
		ttftRecorded bool
		ttftDuration time.Duration
	)

	dispatchEvent := func(evType string, payload string) (bool, error) {
		if payload == "[DONE]" {
			if !ttftRecorded {
				ttftDuration = time.Since(startTime)
				ttftRecorded = true
				if c.metrics != nil {
					c.metrics.RecordTTFT(ttftDuration)
				}
			}
			finalChunk := scheduler.StreamChunk{
				ID:          req.ID,
				Content:     "",
				IsLast:      true,
				TokenIndex:  tokenCount + 1,
				WorkerID:    worker.WorkerID,
				TTFT:        ttftDuration,
				KVCacheHit:  isKVHit,
				TotalTokens: tokenCount,
			}
			select {
			case req.ResponseChan <- finalChunk:
				return true, nil
			case <-callCtx.Done():
				return false, callCtx.Err()
			}
		}

		if evType == "error" {
			return false, fmt.Errorf("upstream SSE error: %s", extractUpstreamErrorMessage(http.StatusBadGateway, []byte(payload)))
		}

		var evt upstreamStreamEvent
		if err := json.Unmarshal([]byte(payload), &evt); err != nil {
			return false, fmt.Errorf("%w: %v", ErrMalformedSSE, err)
		}
		if evt.Error != nil {
			msg := strings.TrimSpace(evt.Error.Message)
			if msg == "" {
				msg = "upstream stream error"
			}
			return false, fmt.Errorf("upstream SSE error: %s", msg)
		}

		for _, ch := range evt.Choices {
			if ch.Delta.Content == "" {
				continue
			}
			if !ttftRecorded {
				ttftDuration = time.Since(startTime)
				ttftRecorded = true
				if c.metrics != nil {
					c.metrics.RecordTTFT(ttftDuration)
				}
			}
			tokenCount++
			chunk := scheduler.StreamChunk{
				ID:          req.ID,
				Content:     ch.Delta.Content,
				IsLast:      false,
				TokenIndex:  tokenCount,
				WorkerID:    worker.WorkerID,
				TTFT:        ttftDuration,
				KVCacheHit:  isKVHit,
				TotalTokens: tokenCount,
			}
			select {
			case req.ResponseChan <- chunk:
				if c.metrics != nil {
					c.metrics.AddTokens(1)
				}
			case <-callCtx.Done():
				return false, callCtx.Err()
			}
		}
		return false, nil
	}

	for {
		if err := callCtx.Err(); err != nil {
			return err
		}

		line, readErr := readBoundedSSELine(br, maxSSEEventBytes)
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				// Per the SSE spec, events are dispatched only on an actual blank-line
				// delimiter; EOF with pending data (including [DONE]) is incomplete.
				return ErrIncompleteUpstreamSSE
			}
			return fmt.Errorf("read upstream SSE stream: %w", readErr)
		}

		if line == "" {
			if len(dataLines) > 0 {
				payload := strings.Join(dataLines, "\n")
				currType := eventType
				dataLines = dataLines[:0]
				eventBytes = 0
				eventType = ""

				done, err := dispatchEvent(currType, payload)
				if err != nil {
					return err
				}
				if done {
					return nil
				}
			} else {
				eventType = ""
				eventBytes = 0
			}
			continue
		}

		if !strings.HasPrefix(line, ":") {
			field, value, hasColon := strings.Cut(line, ":")
			if !hasColon {
				field = line
				value = ""
			}
			if strings.HasPrefix(value, " ") {
				value = value[1:]
			}

			switch field {
			case "data":
				added := len(value)
				if len(dataLines) > 0 {
					added++ // '\n' separator between multi-line data fields
				}
				if eventBytes+added > maxSSEEventBytes {
					return fmt.Errorf("%w: SSE event exceeded %d bytes", ErrUpstreamResponseTooLarge, maxSSEEventBytes)
				}
				eventBytes += added
				dataLines = append(dataLines, value)
			case "event":
				eventType = value
			}
		}
	}
}

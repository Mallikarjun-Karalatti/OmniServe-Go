package cluster

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"mime"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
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

	defaultMaxAttempts     = 1
	maxAllowedAttempts     = 10
	defaultBaseBackoff     = 20 * time.Millisecond
	defaultMaxBackoff      = 250 * time.Millisecond
	defaultMaxRetryRatio   = 0.2
	defaultMinRetryReserve = 3.0
	defaultMaxRetryTokens  = 20.0

	defaultHealthInterval       = 2 * time.Second
	defaultHealthTimeout        = 1 * time.Second
	defaultHealthMaxConcurrency = 8
)

// RetryPolicy configures bounded, budget-controlled retries for real upstream
// requests. Retries are opt-in: DefaultRetryPolicy sets MaxAttempts to 1 (disabled).
//
// Zero values for MaxRetryRatio or MaxRetryTokens intentionally disable
// replenishment or the retry budget respectively rather than enabling unlimited
// retries. Callers enabling retries should start from DefaultRetryPolicy or set
// MaxRetryTokens explicitly.
//
// Duplicate compute caveat: POST /v1/chat/completions may already have started
// executing on an upstream worker when a transport failure or 408/504 occurs.
// Retrying can therefore duplicate GPU compute even before any client-visible
// content is emitted. This policy does not provide exactly-once inference execution.
type RetryPolicy struct {
	MaxAttempts     int           // Total attempts including initial (< 1 normalized to 1, > 10 clamped to 10).
	BaseBackoff     time.Duration // Initial exponential backoff cap (< 0 normalized to 0).
	MaxBackoff      time.Duration // Maximum backoff cap (< 0 normalized to 0).
	MaxRetryRatio   float64       // Credits added per logical request (>= 0; 0 disables replenishment).
	MinRetryReserve float64       // Initial token balance (>= 0, capped by MaxRetryTokens).
	MaxRetryTokens  float64       // Maximum token balance (>= 0; 0 disables budget entirely).
	RetryTimeout    bool          // Whether registry inferenceTimeout may be retried (default false).
}

// DefaultRetryPolicy returns conservative defaults with retries disabled (MaxAttempts=1).
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts:     defaultMaxAttempts,
		BaseBackoff:     defaultBaseBackoff,
		MaxBackoff:      defaultMaxBackoff,
		MaxRetryRatio:   defaultMaxRetryRatio,
		MinRetryReserve: defaultMinRetryReserve,
		MaxRetryTokens:  defaultMaxRetryTokens,
		RetryTimeout:    false,
	}
}

func normalizeRetryPolicy(p RetryPolicy) RetryPolicy {
	if p.MaxAttempts < 1 {
		p.MaxAttempts = 1
	} else if p.MaxAttempts > maxAllowedAttempts {
		p.MaxAttempts = maxAllowedAttempts
	}
	if p.BaseBackoff < 0 {
		p.BaseBackoff = 0
	}
	if p.MaxBackoff < 0 {
		p.MaxBackoff = 0
	}
	if p.MaxBackoff == 0 {
		p.MaxBackoff = p.BaseBackoff
	} else if p.MaxBackoff < p.BaseBackoff {
		p.BaseBackoff = p.MaxBackoff
	}
	if math.IsNaN(p.MaxRetryRatio) || math.IsInf(p.MaxRetryRatio, 0) || p.MaxRetryRatio < 0 {
		p.MaxRetryRatio = 0
	}
	if math.IsNaN(p.MaxRetryTokens) || math.IsInf(p.MaxRetryTokens, 0) || p.MaxRetryTokens < 0 {
		p.MaxRetryTokens = 0
	}
	if math.IsNaN(p.MinRetryReserve) || math.IsInf(p.MinRetryReserve, 0) || p.MinRetryReserve < 0 {
		p.MinRetryReserve = 0
	}
	if p.MinRetryReserve > p.MaxRetryTokens {
		p.MinRetryReserve = p.MaxRetryTokens
	}
	return p
}

type retryBudget struct {
	mu     sync.Mutex
	tokens float64
	max    float64
	ratio  float64
}

func newRetryBudget(policy RetryPolicy) *retryBudget {
	return &retryBudget{
		tokens: policy.MinRetryReserve,
		max:    policy.MaxRetryTokens,
		ratio:  policy.MaxRetryRatio,
	}
}

func (rb *retryBudget) RecordRequest() {
	if rb == nil || rb.ratio <= 0 || rb.max <= 0 {
		return
	}
	rb.mu.Lock()
	rb.tokens += rb.ratio
	if rb.tokens > rb.max {
		rb.tokens = rb.max
	}
	rb.mu.Unlock()
}

func (rb *retryBudget) AllowRetry() bool {
	if rb == nil || rb.max <= 0 {
		return false
	}
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if rb.tokens < 1.0 {
		return false
	}
	rb.tokens -= 1.0
	return true
}

func isRetryableUpstreamError(err error, retryTimeout bool) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrMalformedUpstreamResponse) ||
		errors.Is(err, ErrMalformedSSE) ||
		errors.Is(err, ErrUnexpectedContentType) ||
		errors.Is(err, ErrUpstreamResponseTooLarge) ||
		errors.Is(err, ErrNilResponseChan) ||
		errors.Is(err, ErrNoAvailableWorkers) {
		return false
	}
	var upErr *UpstreamError
	if errors.As(err, &upErr) {
		switch upErr.StatusCode {
		case http.StatusRequestTimeout, // 408
			http.StatusTooManyRequests,    // 429
			http.StatusBadGateway,         // 502
			http.StatusServiceUnavailable, // 503
			http.StatusGatewayTimeout:     // 504
			return true
		default:
			// Ordinary 4xx and 500 are not retryable.
			return false
		}
	}
	if errors.Is(err, ErrWorkerUnavailable) || errors.Is(err, ErrWorkerOverloaded) || errors.Is(err, ErrWorkerDraining) {
		// Selected worker tripped its breaker, was marked unavailable/draining,
		// or reached MaxConcurrent before HTTP dispatch; no request bytes were sent.
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return retryTimeout
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		// Check *url.Error before net.Error because *url.Error implements net.Error;
		// classify its underlying cause so permanent errors (e.g., TLS cert failures)
		// are not retried.
		return isRetryableUpstreamError(urlErr.Err, retryTimeout)
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	return false
}

var (
	ErrNoAvailableWorkers        = errors.New("no healthy inference workers available in cluster")
	ErrWorkerNotFound            = errors.New("worker not found")
	ErrInvalidWorker             = errors.New("invalid worker")
	ErrWorkerUnavailable         = errors.New("circuit breaker open / unavailable")
	ErrWorkerOverloaded          = errors.New("all healthy inference workers are at concurrency capacity")
	ErrWorkerDraining            = errors.New("worker is draining")
	ErrInvalidHealthConfig       = errors.New("invalid health check configuration")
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

type syncLifecycleState int

const (
	syncIdle syncLifecycleState = iota
	syncRunning
	syncStopping
	syncStopped

	defaultSyncBackoffBase = 50 * time.Millisecond
	defaultSyncBackoffMax  = 2 * time.Second
)

// ClusterRegistry manages all registered inference backends and background health checks.
type ClusterRegistry struct {
	mu               sync.RWMutex
	workers          map[string]*WorkerNode
	workerList       []*WorkerNode
	ring             *router.HashRing
	metrics          *telemetry.MetricsCollector
	httpClient       *http.Client // Health checks only.
	clientMu         sync.RWMutex // Guards inferenceClient replacement (never held with mu/healthMu/retryMu).
	inferenceClient  *http.Client // Inference forwarding (no total Timeout; per-call context timeout).
	inferenceTimeout atomic.Int64 // Per-request inference timeout in nanoseconds.

	retryMu     sync.RWMutex
	retryPolicy RetryPolicy
	retryBudget *retryBudget
	randFloat64 func() float64 // Optional test hook for deterministic jitter.

	roundRobinIdx uint64

	// Health-check lifecycle and configuration fields guarded by healthMu. Never hold healthMu and mu together.
	healthInterval       time.Duration
	healthTimeout        time.Duration
	healthMaxConcurrency int
	workerTTL            time.Duration // 0 disables stale-worker TTL expiration.
	healthMu             sync.Mutex
	healthState          healthState
	healthCancel         context.CancelFunc
	healthDone           chan struct{}
	healthWG             sync.WaitGroup

	// Membership revision and epoch guarded by c.mu.
	lastAppliedRevision uint64
	lastAppliedEpoch    string

	// Membership sync lifecycle guarded by syncMu. Never hold syncMu with mu, healthMu, clientMu, or retryMu.
	syncMu          sync.Mutex
	syncState       syncLifecycleState
	syncCancel      context.CancelFunc
	syncDone        chan struct{}
	syncWG          sync.WaitGroup
	syncBackoffBase time.Duration
	syncBackoffMax  time.Duration
	syncRandFloat   func() float64
	syncLastErr     error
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
		healthInterval:       defaultHealthInterval,
		healthTimeout:        defaultHealthTimeout,
		healthMaxConcurrency: defaultHealthMaxConcurrency,
		healthState:          healthIdle,
		healthDone:           make(chan struct{}),
		syncState:            syncIdle,
		syncDone:             make(chan struct{}),
		syncBackoffBase:      defaultSyncBackoffBase,
		syncBackoffMax:       defaultSyncBackoffMax,
		retryPolicy:          DefaultRetryPolicy(),
		retryBudget:          newRetryBudget(DefaultRetryPolicy()),
	}
	cr.inferenceTimeout.Store(int64(defaultInferenceTimeout))
	return cr
}

// SetRetryPolicy replaces the retry policy and resets the retry budget.
// Invalid values are normalized safely. Never hold retryMu with mu or healthMu.
func (c *ClusterRegistry) SetRetryPolicy(policy RetryPolicy) {
	normalized := normalizeRetryPolicy(policy)
	budget := newRetryBudget(normalized)
	c.retryMu.Lock()
	c.retryPolicy = normalized
	c.retryBudget = budget
	c.retryMu.Unlock()
}

func (c *ClusterRegistry) snapshotRetryPolicy() (RetryPolicy, *retryBudget) {
	c.retryMu.RLock()
	defer c.retryMu.RUnlock()
	return c.retryPolicy, c.retryBudget
}

func (c *ClusterRegistry) computeBackoff(policy RetryPolicy, retryNum int) time.Duration {
	if policy.BaseBackoff <= 0 || policy.MaxBackoff <= 0 {
		return 0
	}
	capDelay := policy.BaseBackoff
	for i := 1; i < retryNum; i++ {
		if capDelay >= policy.MaxBackoff/2 {
			capDelay = policy.MaxBackoff
			break
		}
		capDelay *= 2
	}
	if capDelay > policy.MaxBackoff {
		capDelay = policy.MaxBackoff
	}

	c.retryMu.RLock()
	jitterFn := c.randFloat64
	c.retryMu.RUnlock()
	if jitterFn == nil {
		jitterFn = rand.Float64
	}

	f := jitterFn()
	if math.IsNaN(f) || f < 0 {
		f = 0
	} else if f > 1 {
		f = 1
	}
	return time.Duration(f * float64(capDelay))
}

// SetInferenceTimeout configures the per-request timeout used for real upstream
// inference calls. Non-positive values are ignored.
func (c *ClusterRegistry) SetInferenceTimeout(d time.Duration) {
	if d <= 0 {
		return
	}
	c.inferenceTimeout.Store(int64(d))
}

// SetMaxConnsPerHost configures the optional per-host connection cap on the
// inference HTTP transport (<= 0 disables the cap, matching the default).
//
// WorkerNode.MaxConcurrent is the primary inference execution bound; this
// transport-level limit is an additional safety control, not a substitute for
// worker slot accounting.
func (c *ClusterRegistry) SetMaxConnsPerHost(n int) {
	if n < 0 {
		n = 0
	}
	c.clientMu.Lock()
	defer c.clientMu.Unlock()

	var tr http.RoundTripper
	if c.inferenceClient != nil && c.inferenceClient.Transport != nil {
		if base, ok := c.inferenceClient.Transport.(*http.Transport); ok {
			cloned := base.Clone()
			cloned.MaxConnsPerHost = n
			tr = cloned
		} else {
			tr = c.inferenceClient.Transport
		}
	} else if base, ok := http.DefaultTransport.(*http.Transport); ok {
		cloned := base.Clone()
		cloned.MaxIdleConnsPerHost = 64
		cloned.IdleConnTimeout = 90 * time.Second
		cloned.MaxConnsPerHost = n
		tr = cloned
	}

	c.inferenceClient = &http.Client{
		Transport: tr,
	}
}

func validateWorkerURL(rawURL string) error {
	if rawURL == "" || strings.TrimSpace(rawURL) != rawURL {
		return fmt.Errorf("%w: empty or padded worker URL", ErrInvalidWorker)
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("%w: malformed worker URL: %v", ErrInvalidWorker, err)
	}
	if !strings.HasPrefix(rawURL, "http://") && !strings.HasPrefix(rawURL, "https://") {
		return fmt.Errorf("%w: worker URL scheme must be http or https", ErrInvalidWorker)
	}
	if u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("%w: worker URL must include a non-empty host", ErrInvalidWorker)
	}
	if strings.HasSuffix(u.Host, ":") {
		return fmt.Errorf("%w: worker URL has empty port", ErrInvalidWorker)
	}
	if portStr := u.Port(); portStr != "" {
		port, err := strconv.Atoi(portStr)
		if err != nil || port < 1 || port > 65535 {
			return fmt.Errorf("%w: invalid worker URL port %q", ErrInvalidWorker, portStr)
		}
	}
	return nil
}

// TryRegisterWorker validates and registers a worker node in the registry and
// updates the hash ring. It returns ErrInvalidWorker without acquiring locks or
// mutating state when w is nil, w.WorkerID is empty/whitespace, or w.URL is not
// a valid http/https URL with a host and valid optional port. Valid IDs and URLs
// are preserved verbatim (not rewritten). Re-registering an existing WorkerID
// replaces the node in place unless the registered worker is draining, in which
// case ErrWorkerDraining is returned.
func (c *ClusterRegistry) TryRegisterWorker(w *WorkerNode) error {
	if w == nil || strings.TrimSpace(w.WorkerID) == "" {
		return ErrInvalidWorker
	}
	if err := validateWorkerURL(w.URL); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if existing, exists := c.workers[w.WorkerID]; exists {
		if existing.IsDraining() {
			return fmt.Errorf("worker %s: %w", w.WorkerID, ErrWorkerDraining)
		}
		c.workers[w.WorkerID] = w
		for i, existingItem := range c.workerList {
			if existingItem.WorkerID == w.WorkerID {
				c.workerList[i] = w
				break
			}
		}
		return nil
	}

	c.workers[w.WorkerID] = w
	c.workerList = append(c.workerList, w)
	c.ring.AddWorker(w.WorkerID)
	w.Breaker.MarkHealthyNow()
	return nil
}

// RegisterWorker adds a worker node to the registry and updates the hash ring.
// Invalid registrations (nil worker or blank ID) are safely ignored. Callers
// that need error feedback should use TryRegisterWorker.
func (c *ClusterRegistry) RegisterWorker(w *WorkerNode) {
	_ = c.TryRegisterWorker(w)
}

// UnregisterWorker removes a worker node and updates the hash ring.
// Empty and unknown worker IDs are safe no-ops.
func (c *ClusterRegistry) UnregisterWorker(workerID string) {
	if workerID == "" {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if _, exists := c.workers[workerID]; !exists {
		return
	}

	delete(c.workers, workerID)
	capHint := len(c.workerList) - 1
	if capHint < 0 {
		capHint = 0
	}
	newList := make([]*WorkerNode, 0, capHint)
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
	return c.selectWorkerExcluding(prefixHash, strategy, nil)
}

func (c *ClusterRegistry) selectWorkerExcluding(prefixHash uint64, strategy string, excluded map[string]struct{}) (*WorkerNode, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if len(c.workerList) == 0 {
		return nil, ErrNoAvailableWorkers
	}

	hasHealthy := false
	healthyFilter := func(workerID string) bool {
		if _, skip := excluded[workerID]; skip {
			return false
		}
		w, ok := c.workers[workerID]
		if !ok || w.IsDraining() || !w.Breaker.IsAvailable() {
			return false
		}
		hasHealthy = true
		return w.HasCapacity()
	}

	switch strategy {
	case "random":
		healthyWorkers := make([]*WorkerNode, 0, len(c.workerList))
		for _, w := range c.workerList {
			if healthyFilter(w.WorkerID) {
				healthyWorkers = append(healthyWorkers, w)
			}
		}
		if len(healthyWorkers) == 0 {
			if hasHealthy {
				return nil, ErrWorkerOverloaded
			}
			return nil, ErrNoAvailableWorkers
		}
		return healthyWorkers[rand.Intn(len(healthyWorkers))], nil

	case "round-robin":
		healthyWorkers := make([]*WorkerNode, 0, len(c.workerList))
		for _, w := range c.workerList {
			if healthyFilter(w.WorkerID) {
				healthyWorkers = append(healthyWorkers, w)
			}
		}
		if len(healthyWorkers) == 0 {
			if hasHealthy {
				return nil, ErrWorkerOverloaded
			}
			return nil, ErrNoAvailableWorkers
		}
		idx := atomic.AddUint64(&c.roundRobinIdx, 1) % uint64(len(healthyWorkers))
		return healthyWorkers[idx], nil

	default: // "prefix-hash" (default KV-cache affinity routing)
		workerID, err := c.ring.GetWorker(prefixHash, healthyFilter)
		if err != nil {
			if hasHealthy {
				return nil, ErrWorkerOverloaded
			}
			if errors.Is(err, router.ErrNoHealthyWorkers) {
				return nil, ErrNoAvailableWorkers
			}
			return nil, err
		}
		w, ok := c.workers[workerID]
		if !ok {
			return nil, ErrWorkerNotFound
		}
		return w, nil
	}
}

// hasAvailableWorkerExcluding reports whether at least one non-excluded worker
// is not draining, has an available circuit breaker, and has concurrency capacity
// without advancing round-robin or invoking random selection.
func (c *ClusterRegistry) hasAvailableWorkerExcluding(excluded map[string]struct{}) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for _, w := range c.workerList {
		if _, skip := excluded[w.WorkerID]; skip {
			continue
		}
		if !w.IsDraining() && w.Breaker.IsAvailable() && w.HasCapacity() {
			return true
		}
	}
	return false
}

// SetWorkerDraining sets or clears the administrative drain flag on a registered
// worker without modifying its circuit-breaker state. The flag update occurs
// while holding c.mu.RLock so it applies to the currently registered pointer.
func (c *ClusterRegistry) SetWorkerDraining(workerID string, draining bool) error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	w, exists := c.workers[workerID]
	if !exists {
		return ErrWorkerNotFound
	}
	w.SetDraining(draining)
	return nil
}

// DrainWorker marks the currently registered worker pointer as draining, releases
// the registry lock, and waits until its ActiveRequests reaches zero or ctx expires.
// If ActiveRequests is already zero, DrainWorker completes immediately (even if
// ctx is already cancelled). When ActiveRequests > 0 and ctx expires or is
// cancelled, it returns ctx.Err(), leaves the worker marked draining, and never
// unregisters it. When unregister is true and ActiveRequests reaches zero, it
// removes the worker only if the registry still maps workerID to the exact
// captured pointer.
func (c *ClusterRegistry) DrainWorker(ctx context.Context, workerID string, unregister bool) error {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	w, exists := c.workers[workerID]
	if !exists {
		c.mu.Unlock()
		return ErrWorkerNotFound
	}
	w.SetDraining(true)
	c.mu.Unlock()

	maybeUnregister := func() {
		if !unregister {
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		current, ok := c.workers[workerID]
		if !ok || current != w {
			return
		}
		delete(c.workers, workerID)
		capHint := len(c.workerList) - 1
		if capHint < 0 {
			capHint = 0
		}
		newList := make([]*WorkerNode, 0, capHint)
		for _, item := range c.workerList {
			if item.WorkerID != workerID {
				newList = append(newList, item)
			}
		}
		c.workerList = newList
		c.ring.RemoveWorker(workerID)
	}

	if atomic.LoadInt64(&w.ActiveRequests) == 0 {
		maybeUnregister()
		return nil
	}

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if atomic.LoadInt64(&w.ActiveRequests) == 0 {
				maybeUnregister()
				return nil
			}
		}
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

// Stop terminally stops background health checks and membership synchronization,
// cancelling any in-flight worker ping or store watch. Stop is safe for
// concurrent and repeated calls: every caller blocks until both loops finish.
func (c *ClusterRegistry) Stop() {
	healthCancel, waitHealth := c.beginStopHealthChecks()
	syncCancel, waitSync := c.beginStopMembershipSync()
	if healthCancel != nil {
		healthCancel()
	}
	if syncCancel != nil {
		syncCancel()
	}
	waitHealth()
	waitSync()
}

func (c *ClusterRegistry) beginStopHealthChecks() (context.CancelFunc, func()) {
	c.healthMu.Lock()
	switch c.healthState {
	case healthIdle:
		c.healthState = healthStopped
		close(c.healthDone)
		c.healthMu.Unlock()
		return nil, func() {}
	case healthRunning:
		c.healthState = healthStopping
		cancel := c.healthCancel
		c.healthMu.Unlock()
		return cancel, func() {
			c.healthWG.Wait()
			c.healthMu.Lock()
			c.healthState = healthStopped
			close(c.healthDone)
			c.healthMu.Unlock()
		}
	case healthStopping, healthStopped:
		done := c.healthDone
		c.healthMu.Unlock()
		return nil, func() { <-done }
	default:
		c.healthMu.Unlock()
		return nil, func() {}
	}
}

func (c *ClusterRegistry) beginStopMembershipSync() (context.CancelFunc, func()) {
	c.syncMu.Lock()
	switch c.syncState {
	case syncIdle:
		c.syncState = syncStopped
		close(c.syncDone)
		c.syncMu.Unlock()
		return nil, func() {}
	case syncRunning:
		c.syncState = syncStopping
		cancel := c.syncCancel
		c.syncMu.Unlock()
		return cancel, func() {
			c.syncWG.Wait()
			c.syncMu.Lock()
			c.syncState = syncStopped
			close(c.syncDone)
			c.syncMu.Unlock()
		}
	case syncStopping, syncStopped:
		done := c.syncDone
		c.syncMu.Unlock()
		return nil, func() { <-done }
	default:
		c.syncMu.Unlock()
		return nil, func() {}
	}
}

// LastAppliedRevision returns the highest membership revision applied to this registry.
func (c *ClusterRegistry) LastAppliedRevision() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastAppliedRevision
}

// LastSyncError returns the most recent membership synchronization or
// reconciliation error, or nil when the last operation succeeded.
func (c *ClusterRegistry) LastSyncError() error {
	c.syncMu.Lock()
	defer c.syncMu.Unlock()
	return c.syncLastErr
}

func (c *ClusterRegistry) setSyncError(err error) {
	c.syncMu.Lock()
	c.syncLastErr = err
	c.syncMu.Unlock()
	if err != nil && c.metrics != nil {
		c.metrics.IncMembershipSyncErrors()
	}
}

// ApplyMembershipSnapshot atomically reconciles the registry with a desired
// membership snapshot sorted by WorkerID. Stale snapshots (revision <=
// lastAppliedRevision) are ignored. When an existing worker's endpoint/capacity
// matches, its pointer and local runtime state (breaker, active requests, KV cache)
// are preserved. Changing URL, MaxConcurrent, or IsMock on a draining worker is
// rejected with ErrWorkerDraining without applying any partial changes.
func (c *ClusterRegistry) ApplyMembershipSnapshot(members []MemberRecord, revision uint64) error {
	return c.ApplyMembershipSnapshotForEpoch(members, revision, "")
}

// ApplyMembershipSnapshotForEpoch behaves like ApplyMembershipSnapshot, and when
// epoch is non-empty and differs from the previously applied non-empty epoch,
// atomically resets the revision baseline before reconciling the new snapshot.
// An ordinary stale snapshot with the same (or empty) epoch is still ignored.
func (c *ClusterRegistry) ApplyMembershipSnapshotForEpoch(members []MemberRecord, revision uint64, epoch string) error {
	sorted := make([]MemberRecord, len(members))
	copy(sorted, members)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].ID < sorted[j].ID
	})
	for _, rec := range sorted {
		if err := validateMemberRecord(rec); err != nil {
			return err
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	epochChanged := epoch != "" && c.lastAppliedEpoch != "" && epoch != c.lastAppliedEpoch
	if !epochChanged && revision <= c.lastAppliedRevision && (revision > 0 || c.lastAppliedRevision > 0) {
		return nil
	}

	// Validate all drain-replacement constraints before mutating any state so
	// concurrent routing never sees a partially applied snapshot.
	for _, rec := range sorted {
		if existing, ok := c.workers[rec.ID]; ok && existing.IsDraining() {
			if existing.URL != rec.URL ||
				existing.MaxConcurrent != effectiveMaxConcurrent(rec.MaxConcurrent) ||
				existing.IsMock != rec.IsMock {
				return fmt.Errorf("worker %s: %w", rec.ID, ErrWorkerDraining)
			}
		}
	}

	desired := make(map[string]struct{}, len(sorted))
	for _, rec := range sorted {
		desired[rec.ID] = struct{}{}
		c.applyMemberLocked(rec)
	}

	for id := range c.workers {
		if _, keep := desired[id]; !keep {
			c.removeWorkerLocked(id)
		}
	}

	if epoch != "" {
		c.lastAppliedEpoch = epoch
	}
	c.lastAppliedRevision = revision
	if c.metrics != nil {
		if epochChanged {
			c.metrics.IncMembershipEpochResets()
		}
		c.metrics.SetMembershipLastRevision(revision)
	}
	return nil
}

// ApplyMembershipEvent atomically applies a single monotonic membership event.
// Stale or duplicate events (ev.Revision <= lastAppliedRevision) are ignored.
func (c *ClusterRegistry) ApplyMembershipEvent(ev MembershipEvent) error {
	switch ev.Type {
	case MembershipPut:
		if err := validateMemberRecord(ev.Record); err != nil {
			return err
		}
	case MembershipDelete:
		if strings.TrimSpace(ev.Record.ID) == "" {
			return fmt.Errorf("%w: empty worker ID", ErrInvalidWorker)
		}
	case MembershipReset:
		return ErrRevisionCompacted
	default:
		return fmt.Errorf("unknown membership event type %q", ev.Type)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if ev.Revision <= c.lastAppliedRevision {
		return nil
	}

	switch ev.Type {
	case MembershipPut:
		if existing, ok := c.workers[ev.Record.ID]; ok && existing.IsDraining() {
			if existing.URL != ev.Record.URL ||
				existing.MaxConcurrent != effectiveMaxConcurrent(ev.Record.MaxConcurrent) ||
				existing.IsMock != ev.Record.IsMock {
				return fmt.Errorf("worker %s: %w", ev.Record.ID, ErrWorkerDraining)
			}
		}
		c.applyMemberLocked(ev.Record)
	case MembershipDelete:
		c.removeWorkerLocked(ev.Record.ID)
	}

	c.lastAppliedRevision = ev.Revision
	if c.metrics != nil {
		c.metrics.SetMembershipLastRevision(ev.Revision)
	}
	return nil
}

func (c *ClusterRegistry) applyMemberLocked(rec MemberRecord) {
	effMax := effectiveMaxConcurrent(rec.MaxConcurrent)
	if existing, ok := c.workers[rec.ID]; ok {
		if existing.URL == rec.URL && existing.MaxConcurrent == effMax && existing.IsMock == rec.IsMock {
			// Preserve exact *WorkerNode pointer and all local runtime state.
			existing.SetDraining(rec.Draining)
			return
		}
		replacement := NewWorkerNode(rec.ID, rec.URL, effMax, rec.IsMock)
		replacement.SetDraining(rec.Draining)
		replacement.Breaker.MarkHealthyNow()
		c.workers[rec.ID] = replacement
		for i, item := range c.workerList {
			if item.WorkerID == rec.ID {
				c.workerList[i] = replacement
				break
			}
		}
		return
	}

	node := NewWorkerNode(rec.ID, rec.URL, effMax, rec.IsMock)
	node.SetDraining(rec.Draining)
	node.Breaker.MarkHealthyNow()
	c.workers[rec.ID] = node
	c.workerList = append(c.workerList, node)
	c.ring.AddWorker(rec.ID)
}

func (c *ClusterRegistry) removeWorkerLocked(workerID string) {
	if _, exists := c.workers[workerID]; !exists {
		return
	}
	delete(c.workers, workerID)
	capHint := len(c.workerList) - 1
	if capHint < 0 {
		capHint = 0
	}
	newList := make([]*WorkerNode, 0, capHint)
	for _, w := range c.workerList {
		if w.WorkerID != workerID {
			newList = append(newList, w)
		}
	}
	c.workerList = newList
	c.ring.RemoveWorker(workerID)
}

// StartMembershipSync starts reconciling desired worker membership from store.
// It performs an initial List snapshot, then watches for incremental updates,
// reconnecting with bounded exponential backoff and jitter on disconnects and
// falling back to List on ErrRevisionCompacted. Store outages retain
// last-known-good local membership. Shutdown is integrated with Stop().
func (c *ClusterRegistry) StartMembershipSync(ctx context.Context, store MembershipStore) error {
	if store == nil {
		return ErrNilMembershipStore
	}
	if ctx == nil {
		ctx = context.Background()
	}

	c.syncMu.Lock()
	switch c.syncState {
	case syncStopping, syncStopped:
		c.syncMu.Unlock()
		return ErrRegistryStopped
	case syncRunning:
		c.syncMu.Unlock()
		return ErrSyncAlreadyRunning
	}

	syncCtx, syncCancel := context.WithCancel(ctx)
	c.syncCancel = syncCancel
	c.syncState = syncRunning
	c.syncWG.Add(1)
	c.syncMu.Unlock()

	go c.runMembershipSyncLoop(syncCtx, syncCancel, store)
	return nil
}

func (c *ClusterRegistry) syncBackoffDelay(attempt int) time.Duration {
	c.syncMu.Lock()
	base := c.syncBackoffBase
	maxDelay := c.syncBackoffMax
	jitterFn := c.syncRandFloat
	c.syncMu.Unlock()

	if base <= 0 {
		base = defaultSyncBackoffBase
	}
	if maxDelay <= 0 {
		maxDelay = defaultSyncBackoffMax
	}
	if maxDelay < base {
		maxDelay = base
	}

	capDelay := base
	for i := 1; i < attempt; i++ {
		if capDelay >= maxDelay/2 {
			capDelay = maxDelay
			break
		}
		capDelay *= 2
	}
	if capDelay > maxDelay {
		capDelay = maxDelay
	}
	if jitterFn == nil {
		jitterFn = rand.Float64
	}
	f := jitterFn()
	if math.IsNaN(f) || f < 0 {
		f = 0
	} else if f > 1 {
		f = 1
	}
	return time.Duration(f * float64(capDelay))
}

func (c *ClusterRegistry) runMembershipSyncLoop(ctx context.Context, cancel context.CancelFunc, store MembershipStore) {
	defer c.syncWG.Done()
	defer cancel()

	needResync := true
	attempt := 0

	for {
		if ctx.Err() != nil {
			return
		}

		if needResync {
			var (
				members []MemberRecord
				rev     uint64
				epoch   string
				err     error
			)
			if es, ok := store.(interface {
				ListWithEpoch(ctx context.Context) ([]MemberRecord, uint64, string, error)
			}); ok {
				members, rev, epoch, err = es.ListWithEpoch(ctx)
			} else {
				members, rev, err = store.List(ctx)
			}
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				c.setSyncError(err)
				attempt++
				if waitErr := waitWithContext(ctx, c.syncBackoffDelay(attempt)); waitErr != nil {
					return
				}
				continue
			}
			if err := c.ApplyMembershipSnapshotForEpoch(members, rev, epoch); err != nil {
				// Never mark resync complete or start watching from an unapplied snapshot;
				// retain last-known-good membership, expose the error, and retry with backoff.
				c.setSyncError(err)
				attempt++
				if waitErr := waitWithContext(ctx, c.syncBackoffDelay(attempt)); waitErr != nil {
					return
				}
				continue
			}
			c.setSyncError(nil)
			needResync = false
			attempt = 0
		}

		watchCtx, watchCancel := context.WithCancel(ctx)
		ch, err := store.Watch(watchCtx, c.LastAppliedRevision())
		if err != nil {
			watchCancel()
			if ctx.Err() != nil {
				return
			}
			c.setSyncError(err)
			if errors.Is(err, ErrRevisionCompacted) || errors.Is(err, ErrEpochChanged) {
				needResync = true
				attempt = 0
				continue
			}
			attempt++
			if waitErr := waitWithContext(ctx, c.syncBackoffDelay(attempt)); waitErr != nil {
				return
			}
			continue
		}

		progressed := false
	watchLoop:
		for {
			select {
			case <-ctx.Done():
				watchCancel()
				return
			case ev, ok := <-ch:
				if !ok {
					break watchLoop
				}
				if ev.Type == MembershipReset {
					needResync = true
					progressed = true
					break watchLoop
				}
				if err := c.ApplyMembershipEvent(ev); err != nil {
					// Stop consuming subsequent events so a failed event cannot be
					// permanently bypassed by a later revision. Re-watch from
					// LastAppliedRevision after backoff.
					c.setSyncError(err)
					if errors.Is(err, ErrRevisionCompacted) {
						needResync = true
						progressed = true
					}
					break watchLoop
				}
				c.setSyncError(nil)
				progressed = true
			}
		}
		watchCancel()

		if ctx.Err() != nil {
			return
		}
		if progressed {
			attempt = 0
		} else {
			attempt++
		}
		if !needResync {
			if waitErr := waitWithContext(ctx, c.syncBackoffDelay(attempt)); waitErr != nil {
				return
			}
		}
	}
}

// SetHealthCheckConfig configures health-check interval, per-worker timeout,
// and maximum concurrent pings. Non-positive values are rejected with
// ErrInvalidHealthConfig without modifying existing settings.
func (c *ClusterRegistry) SetHealthCheckConfig(interval, timeout time.Duration, maxConcurrency int) error {
	if interval <= 0 || timeout <= 0 || maxConcurrency <= 0 {
		return ErrInvalidHealthConfig
	}
	c.healthMu.Lock()
	c.healthInterval = interval
	c.healthTimeout = timeout
	c.healthMaxConcurrency = maxConcurrency
	c.healthMu.Unlock()
	return nil
}

// SetWorkerTTL configures the opt-in staleness TTL for workers. When positive,
// non-draining workers with no healthy observation within d are marked StateDead
// during health-check sweeps (never unregistered). Zero or negative disables TTL.
func (c *ClusterRegistry) SetWorkerTTL(d time.Duration) {
	if d < 0 {
		d = 0
	}
	c.healthMu.Lock()
	c.workerTTL = d
	c.healthMu.Unlock()
}

func (c *ClusterRegistry) snapshotHealthConfig() (interval, timeout time.Duration, maxConc int, ttl time.Duration) {
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	interval = c.healthInterval
	if interval <= 0 {
		interval = defaultHealthInterval
	}
	timeout = c.healthTimeout
	if timeout <= 0 {
		timeout = defaultHealthTimeout
	}
	maxConc = c.healthMaxConcurrency
	if maxConc <= 0 {
		maxConc = defaultHealthMaxConcurrency
	}
	ttl = c.workerTTL
	return interval, timeout, maxConc, ttl
}

func (c *ClusterRegistry) pingAllWorkers(ctx context.Context) {
	_, timeout, maxConc, ttl := c.snapshotHealthConfig()

	c.mu.RLock()
	workers := make([]*WorkerNode, len(c.workerList))
	copy(workers, c.workerList)
	c.mu.RUnlock()

	sem := make(chan struct{}, maxConc)
	var wg sync.WaitGroup

	for _, w := range workers {
		if ctx.Err() != nil {
			break
		}
		// Administrative draining is owned by DrainWorker; skip both pings and TTL.
		if w.IsDraining() {
			continue
		}
		if ttl > 0 {
			w.Breaker.ExpireIfStale(ttl)
		}

		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return
		}
		if ctx.Err() != nil {
			<-sem
			break
		}

		wg.Add(1)
		go func(node *WorkerNode) {
			defer wg.Done()
			defer func() { <-sem }()
			pingCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			_ = node.Ping(pingCtx, c.httpClient)
		}(w)
	}

	wg.Wait()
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

// ExecuteRequest executes a single logical request on an assigned worker node,
// performing bounded retries when configured via SetRetryPolicy. ExecuteRequest
// is the sole owner of terminal response-channel completion and logical-request
// active-count accounting; worker active slots and breaker outcomes are recorded
// once per attempt.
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

	// Short-circuit expired/cancelled requests before budget replenishment,
	// worker selection, active-slot accounting, or KV-cache mutation.
	if execCtx.Err() != nil {
		if c.metrics != nil {
			c.metrics.DecActiveRequests(false)
		}
		req.CloseResponse()
		return
	}

	strategy := req.RoutingStrategy
	if strategy == "" {
		strategy = "prefix-hash"
	}

	policy, budget := c.snapshotRetryPolicy()
	// Replenish retry budget once per logical request, never per attempt.
	budget.RecordRequest()

	var (
		terminalErr       error
		terminalSuccess   bool
		terminalCancelled bool
	)
	defer func() {
		if terminalSuccess {
			if c.metrics != nil {
				c.metrics.DecActiveRequests(true)
			}
			req.CloseResponse()
			return
		}
		if terminalCancelled {
			if c.metrics != nil {
				c.metrics.DecActiveRequests(false)
			}
			req.CloseResponse()
			return
		}
		if c.metrics != nil {
			c.metrics.DecActiveRequests(false)
		}
		req.CompleteWithError(terminalErr)
	}()

	var excluded map[string]struct{}
	var lastErr error

	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		if execCtx.Err() != nil {
			terminalCancelled = true
			return
		}

		worker, err := c.selectWorkerExcluding(req.PrefixHash, strategy, excluded)
		if err != nil {
			if attempt == 1 {
				terminalErr = err
			} else {
				terminalErr = lastErr
			}
			return
		}

		attemptStart := time.Now()
		emittedChunk := false
		execErr := c.runAttempt(execCtx, worker, req, attemptStart, &emittedChunk)

		if execErr == nil {
			terminalSuccess = true
			return
		}
		if execCtx.Err() != nil {
			terminalCancelled = true
			return
		}

		lastErr = execErr

		// Retry eligibility checks (all must hold):
		// 1. Caller/batch context live (checked above).
		// 2. Remaining attempt budget available.
		// 3. Real worker (mock workers are never retried).
		// 4. No response content chunk already emitted.
		// 5. Error explicitly retryable (respecting RetryTimeout for registry timeouts).
		if attempt >= policy.MaxAttempts ||
			worker.IsMock ||
			emittedChunk ||
			!isRetryableUpstreamError(execErr, policy.RetryTimeout) {
			terminalErr = lastErr
			return
		}

		if excluded == nil {
			excluded = make(map[string]struct{}, policy.MaxAttempts)
		}
		excluded[worker.WorkerID] = struct{}{}

		// 6. Another healthy, non-excluded worker must exist before consuming budget or sleeping.
		// Use a non-mutating check so round-robin/random state is not consumed by preflight.
		if !c.hasAvailableWorkerExcluding(excluded) {
			terminalErr = lastErr
			return
		}

		// 7. Backoff must fit within remaining caller deadline, and retry budget must allow retry.
		delay := c.computeBackoff(policy, attempt)
		if deadline, hasDeadline := execCtx.Deadline(); hasDeadline && time.Until(deadline) <= delay {
			terminalErr = lastErr
			return
		}
		if !budget.AllowRetry() {
			if c.metrics != nil {
				c.metrics.IncRetryBudgetDenied()
			}
			terminalErr = lastErr
			return
		}

		if err := waitWithContext(execCtx, delay); err != nil {
			terminalCancelled = true
			return
		}
		if c.metrics != nil {
			c.metrics.IncRetries()
		}
	}
}

func (c *ClusterRegistry) runAttempt(
	execCtx context.Context,
	worker *WorkerNode,
	req *scheduler.Request,
	startTime time.Time,
	emittedChunk *bool,
) (execErr error) {
	if worker.IsDraining() {
		return fmt.Errorf("worker %s: %w", worker.WorkerID, ErrWorkerDraining)
	}
	// Fast-path TOCTOU guard for real workers: if the worker became unavailable
	// between selection and dispatch, fail over without bumping active/total
	// counters, mutating KV cache, or recording a breaker failure.
	if !worker.IsMock && (worker.IsSimulatedFailure() || !worker.Breaker.IsAvailable()) {
		return fmt.Errorf("worker %s: %w", worker.WorkerID, ErrWorkerUnavailable)
	}

	// Atomically acquire a worker concurrency slot. Local saturation must never
	// count as a breaker failure or mutate KV cache.
	if !worker.TryIncActive() {
		return fmt.Errorf("worker %s: %w", worker.WorkerID, ErrWorkerOverloaded)
	}
	// Re-check draining after slot acquisition to close the select/acquire vs
	// SetDraining TOCTOU window without touching breaker state or KV cache.
	if worker.IsDraining() {
		worker.decrementActiveFloorZero()
		return fmt.Errorf("worker %s: %w", worker.WorkerID, ErrWorkerDraining)
	}

	req.WorkerID = worker.WorkerID
	if c.metrics != nil {
		c.metrics.IncUpstreamAttempts()
	}

	defer func() {
		switch {
		case execErr == nil:
			latencyMs := float64(time.Since(startTime).Milliseconds())
			worker.DecActiveWithOutcome(latencyMs, OutcomeSuccess)
		case execCtx.Err() != nil:
			// Caller/batch cancellation or caller deadline.
			worker.DecActiveWithOutcome(0, OutcomeCancelled)
		case !worker.IsMock && errors.Is(execErr, ErrWorkerUnavailable):
			// Worker became unavailable between the pre-check above and HTTP
			// dispatch; no request bytes were sent, so release the active slot
			// without recording a breaker failure or latency.
			worker.decrementActiveFloorZero()
		case isClientUpstreamError(execErr):
			// Ordinary upstream 4xx (excluding 408/429) must not degrade a healthy worker.
			worker.DecActiveWithOutcome(0, OutcomeClientError)
		default:
			// Backend failure: 5xx, 408, 429, transport error, malformed/oversized body,
			// or registry inference timeout while caller context is still live.
			worker.DecActiveWithOutcome(0, OutcomeFailure)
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

	if worker.IsMock {
		return c.simulateMockInference(execCtx, worker, req, startTime, isKVHit)
	}
	return c.forwardRealInferenceWithTrack(execCtx, worker, req, startTime, isKVHit, emittedChunk)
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
		return fmt.Errorf("worker %s: %w", worker.WorkerID, ErrWorkerUnavailable)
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

	c.clientMu.RLock()
	client := c.inferenceClient
	c.clientMu.RUnlock()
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
	return c.forwardRealInferenceWithTrack(ctx, worker, req, startTime, isKVHit, nil)
}

func (c *ClusterRegistry) forwardRealInferenceWithTrack(
	ctx context.Context,
	worker *WorkerNode,
	req *scheduler.Request,
	startTime time.Time,
	isKVHit bool,
	emittedChunk *bool,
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
		return fmt.Errorf("worker %s: %w", worker.WorkerID, ErrWorkerUnavailable)
	}
	if req.Stream {
		return c.forwardRealStream(ctx, worker, req, startTime, isKVHit, emittedChunk)
	}
	return c.forwardRealNonStreaming(ctx, worker, req, startTime, isKVHit, emittedChunk)
}

func (c *ClusterRegistry) forwardRealNonStreaming(
	ctx context.Context,
	worker *WorkerNode,
	req *scheduler.Request,
	startTime time.Time,
	isKVHit bool,
	emittedChunk *bool,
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
		if emittedChunk != nil {
			*emittedChunk = true
		}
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
	emittedChunk *bool,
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
				if emittedChunk != nil {
					*emittedChunk = true
				}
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

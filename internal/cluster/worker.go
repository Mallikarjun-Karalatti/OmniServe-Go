package cluster

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"omniserve/internal/telemetry"
)

// WorkerState describes the operational health of a worker backend.
type WorkerState string

const (
	StateHealthy  WorkerState = "Healthy"
	StateDegraded WorkerState = "Degraded"
	StateHalfOpen WorkerState = "HalfOpen"
	StateDead     WorkerState = "Dead"

	defaultFailureThreshold  = 5
	defaultRecoveryThreshold = 2
	defaultOpenTimeout       = 10 * time.Second
)

// CircuitBreaker implements an adaptive circuit breaker for worker health with
// single-probe half-open recovery.
type CircuitBreaker struct {
	mu                   sync.RWMutex
	state                WorkerState
	consecutiveFailures  int64
	consecutiveSuccesses int64
	failureThreshold     int64
	recoveryThreshold    int64
	openTimeout          time.Duration
	openedAt             time.Time // Original entry time into StateDead; preserved across HalfOpen/CancelProbe.
	lastStateChange      time.Time
	lastHealthy          time.Time // Protected by mu so TTL checks serialize cleanly with successes.
	probeInFlight        bool
	probeSeq             uint64
	nowFunc              func() time.Time
}

// NewCircuitBreaker creates a circuit breaker with specified failure threshold.
func NewCircuitBreaker(failureThreshold int64) *CircuitBreaker {
	if failureThreshold <= 0 {
		failureThreshold = defaultFailureThreshold
	}
	now := time.Now()
	return &CircuitBreaker{
		state:             StateHealthy,
		failureThreshold:  failureThreshold,
		recoveryThreshold: defaultRecoveryThreshold,
		openTimeout:       defaultOpenTimeout,
		lastStateChange:   now,
		lastHealthy:       now,
		nowFunc:           time.Now,
	}
}

func (cb *CircuitBreaker) now() time.Time {
	if cb.nowFunc != nil {
		return cb.nowFunc()
	}
	return time.Now()
}

// SetOpenTimeout configures the cooldown before a Dead breaker permits a
// half-open probe. Non-positive values are ignored.
func (cb *CircuitBreaker) SetOpenTimeout(d time.Duration) {
	if d <= 0 {
		return
	}
	cb.mu.Lock()
	cb.openTimeout = d
	cb.mu.Unlock()
}

// MarkHealthyNow records the current timestamp as lastHealthy without altering state.
func (cb *CircuitBreaker) MarkHealthyNow() {
	cb.mu.Lock()
	cb.lastHealthy = cb.now()
	cb.mu.Unlock()
}

// LastHealthy returns the most recent time the worker was observed healthy.
func (cb *CircuitBreaker) LastHealthy() time.Time {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.lastHealthy
}

// State returns current worker circuit state.
func (cb *CircuitBreaker) State() WorkerState {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state
}

// IsAvailable returns true if worker can accept ordinary inference traffic.
// Both Dead and HalfOpen block ordinary traffic.
func (cb *CircuitBreaker) IsAvailable() bool {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state == StateHealthy || cb.state == StateDegraded
}

// IsTripped returns true if circuit breaker is in StateDead.
func (cb *CircuitBreaker) IsTripped() bool {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state == StateDead
}

// RecordSuccess records a successful ordinary execution or non-probe health check.
// Ignored while Dead or HalfOpen so late pre-trip outcomes cannot bypass recovery probes.
func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if cb.state == StateDead || cb.state == StateHalfOpen {
		return
	}

	now := cb.now()
	cb.consecutiveFailures = 0
	cb.consecutiveSuccesses++
	cb.lastHealthy = now

	if cb.state == StateDegraded && cb.consecutiveSuccesses >= cb.recoveryThreshold {
		cb.state = StateHealthy
		cb.lastStateChange = now
	}
}

// RecordFailure records an ordinary execution or non-probe health-check failure.
// Ignored while Dead or HalfOpen so late pre-trip outcomes cannot reset cooldown
// or interfere with an active recovery probe.
func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if cb.state == StateDead || cb.state == StateHalfOpen {
		return
	}

	now := cb.now()
	cb.consecutiveSuccesses = 0
	cb.consecutiveFailures++

	if cb.consecutiveFailures >= cb.failureThreshold {
		cb.state = StateDead
		cb.openedAt = now
		cb.lastStateChange = now
		cb.probeInFlight = false
	} else if cb.consecutiveFailures >= 2 && cb.state == StateHealthy {
		cb.state = StateDegraded
		cb.lastStateChange = now
	}
}

// TryStartProbe transitions Dead -> HalfOpen when the cooldown has elapsed and
// no probe is already active, returning a unique ownership token. Only the holder
// of that token may finalize the probe via RecordProbeSuccess, RecordProbeFailure,
// or CancelProbe. The original openedAt cooldown timestamp is preserved.
func (cb *CircuitBreaker) TryStartProbe() (uint64, bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if cb.state != StateDead || cb.probeInFlight {
		return 0, false
	}
	now := cb.now()
	if cb.openTimeout > 0 && now.Sub(cb.openedAt) < cb.openTimeout {
		return 0, false
	}
	cb.state = StateHalfOpen
	cb.probeInFlight = true
	cb.probeSeq++
	cb.lastStateChange = now
	return cb.probeSeq, true
}

// RecordProbeSuccess completes the active half-open probe owned by token and
// immediately restores StateHealthy while refreshing lastHealthy.
func (cb *CircuitBreaker) RecordProbeSuccess(token uint64) bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if !cb.probeInFlight || token == 0 || token != cb.probeSeq || cb.state != StateHalfOpen {
		return false
	}
	now := cb.now()
	cb.probeInFlight = false
	cb.state = StateHealthy
	cb.consecutiveFailures = 0
	cb.consecutiveSuccesses = 0
	cb.openedAt = time.Time{}
	cb.lastHealthy = now
	cb.lastStateChange = now
	return true
}

// RecordProbeFailure completes the active half-open probe owned by token,
// returns to StateDead, and starts a fresh cooldown period.
func (cb *CircuitBreaker) RecordProbeFailure(token uint64) bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if !cb.probeInFlight || token == 0 || token != cb.probeSeq || cb.state != StateHalfOpen {
		return false
	}
	now := cb.now()
	cb.probeInFlight = false
	cb.state = StateDead
	cb.consecutiveSuccesses = 0
	cb.openedAt = now
	cb.lastStateChange = now
	return true
}

// CancelProbe releases the active half-open probe owned by token and returns
// the breaker to StateDead without resetting the original openedAt cooldown or
// modifying health counters.
func (cb *CircuitBreaker) CancelProbe(token uint64) bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if !cb.probeInFlight || token == 0 || token != cb.probeSeq || cb.state != StateHalfOpen {
		return false
	}
	cb.probeInFlight = false
	cb.state = StateDead
	return true
}

// ExpireIfStale atomically marks a Healthy/Degraded worker Dead when no healthy
// observation occurred within ttl. It never modifies Dead or HalfOpen breakers,
// ensuring TTL sweeps cannot bypass half-open recovery or overwrite a fresh probe success.
func (cb *CircuitBreaker) ExpireIfStale(ttl time.Duration) bool {
	if ttl <= 0 {
		return false
	}
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if cb.state == StateDead || cb.state == StateHalfOpen {
		return false
	}
	now := cb.now()
	if cb.lastHealthy.IsZero() || now.Sub(cb.lastHealthy) <= ttl {
		return false
	}
	cb.state = StateDead
	cb.consecutiveFailures = cb.failureThreshold
	cb.consecutiveSuccesses = 0
	cb.openedAt = now
	cb.lastStateChange = now
	cb.probeInFlight = false
	return true
}

// Reset explicitly restores the breaker to healthy.
func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	now := cb.now()
	cb.state = StateHealthy
	cb.consecutiveFailures = 0
	cb.consecutiveSuccesses = 0
	cb.openedAt = time.Time{}
	cb.lastStateChange = now
	cb.lastHealthy = now
	cb.probeInFlight = false
}

// Trip explicitly marks the worker Dead (used for testing or administrative failover).
func (cb *CircuitBreaker) Trip() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	now := cb.now()
	cb.state = StateDead
	cb.consecutiveFailures = cb.failureThreshold
	cb.consecutiveSuccesses = 0
	cb.openedAt = now
	cb.lastStateChange = now
	cb.probeInFlight = false
}

const (
	// defaultMaxKVCacheEntries bounds per-worker simulated KV-cache tracking to
	// prevent unbounded memory growth under high-cardinality prefix traffic.
	defaultMaxKVCacheEntries = 10000
)

// WorkerNode represents a single GPU inference backend (vLLM, Ollama, or high-fidelity mock).
type WorkerNode struct {
	WorkerID       string
	URL            string
	MaxConcurrent  int64
	ActiveRequests int64
	TotalRequests  int64
	KVCacheHits    int64
	Breaker        *CircuitBreaker
	IsMock         bool

	mu               sync.RWMutex
	latencySum       float64
	latencyCount     int64
	simulatedFailure bool
	draining         atomic.Bool // Administrative drain flag, independent of circuit breaker.

	// KV-Cache tracking
	kvMu       sync.RWMutex
	kvCache    map[uint64]time.Time
	kvOrder    []uint64
	kvHead     int
	maxKVCache int
}

// NewWorkerNode creates a worker node representation.
func NewWorkerNode(id string, url string, maxConcurrent int64, isMock bool) *WorkerNode {
	if maxConcurrent <= 0 {
		maxConcurrent = 256
	}
	return &WorkerNode{
		WorkerID:      id,
		URL:           url,
		MaxConcurrent: maxConcurrent,
		Breaker:       NewCircuitBreaker(5),
		IsMock:        isMock,
		kvCache:       make(map[uint64]time.Time),
		maxKVCache:    defaultMaxKVCacheEntries,
	}
}

// CheckKVCache tests if the prefix hash is present in worker's simulated KV cache.
func (w *WorkerNode) CheckKVCache(prefixHash uint64) bool {
	if prefixHash == 0 {
		return false
	}
	w.kvMu.RLock()
	defer w.kvMu.RUnlock()
	_, found := w.kvCache[prefixHash]
	return found
}

// StoreKVCache records a prefix hash in worker's bounded KV cache using simple
// FIFO eviction once maxKVCache entries are stored. Updating an existing key
// refreshes its timestamp without evicting another entry.
func (w *WorkerNode) StoreKVCache(prefixHash uint64) {
	if prefixHash == 0 {
		return
	}
	w.kvMu.Lock()
	defer w.kvMu.Unlock()

	now := time.Now()
	if _, exists := w.kvCache[prefixHash]; exists {
		w.kvCache[prefixHash] = now
		return
	}

	limit := w.maxKVCache
	if limit <= 0 {
		limit = defaultMaxKVCacheEntries
		w.maxKVCache = limit
	}
	if len(w.kvCache) >= limit {
		oldest := w.kvOrder[w.kvHead]
		delete(w.kvCache, oldest)
		w.kvOrder[w.kvHead] = prefixHash
		w.kvHead = (w.kvHead + 1) % len(w.kvOrder)
	} else {
		w.kvOrder = append(w.kvOrder, prefixHash)
	}
	w.kvCache[prefixHash] = now
}

// SetDraining updates the administrative drain flag independently of circuit-breaker
// health state. A draining worker stops accepting new selections while allowing
// in-flight requests to complete.
func (w *WorkerNode) SetDraining(draining bool) {
	w.draining.Store(draining)
}

// IsDraining reports whether the worker is administratively draining.
func (w *WorkerNode) IsDraining() bool {
	return w.draining.Load()
}

// HasCapacity reports whether the worker can accept another concurrent request.
// MaxConcurrent <= 0 is treated as unlimited.
func (w *WorkerNode) HasCapacity() bool {
	maxConc := atomic.LoadInt64(&w.MaxConcurrent)
	if maxConc <= 0 {
		return true
	}
	return atomic.LoadInt64(&w.ActiveRequests) < maxConc
}

// TryIncActive atomically acquires an active request slot when ActiveRequests is
// below MaxConcurrent (or MaxConcurrent <= 0 for unlimited). On success it
// increments both ActiveRequests and TotalRequests and returns true.
func (w *WorkerNode) TryIncActive() bool {
	maxConc := atomic.LoadInt64(&w.MaxConcurrent)
	for {
		curr := atomic.LoadInt64(&w.ActiveRequests)
		if maxConc > 0 && curr >= maxConc {
			return false
		}
		if atomic.CompareAndSwapInt64(&w.ActiveRequests, curr, curr+1) {
			atomic.AddInt64(&w.TotalRequests, 1)
			return true
		}
	}
}

// IncActive increments active concurrency.
func (w *WorkerNode) IncActive() {
	atomic.AddInt64(&w.ActiveRequests, 1)
	atomic.AddInt64(&w.TotalRequests, 1)
}

// ExecutionOutcome classifies how a worker request ended for active-slot,
// latency, and circuit-breaker accounting.
type ExecutionOutcome int

const (
	OutcomeSuccess ExecutionOutcome = iota
	OutcomeFailure
	OutcomeCancelled
	OutcomeClientError
)

// DecActive decrements active requests and updates metrics.
func (w *WorkerNode) DecActive(latencyMs float64, success bool) {
	if success {
		w.DecActiveWithOutcome(latencyMs, OutcomeSuccess)
		return
	}
	w.DecActiveWithOutcome(0, OutcomeFailure)
}

// DecActiveWithOutcome decrements active requests (never below zero) and updates
// latency and circuit-breaker state according to outcome. Cancellation, client
// errors, and unknown outcomes release the active slot without modifying breaker
// state or latency.
func (w *WorkerNode) DecActiveWithOutcome(latencyMs float64, outcome ExecutionOutcome) {
	w.decrementActiveFloorZero()
	switch outcome {
	case OutcomeSuccess:
		w.Breaker.RecordSuccess()
		w.mu.Lock()
		w.latencySum += latencyMs
		w.latencyCount++
		w.mu.Unlock()
	case OutcomeFailure:
		w.Breaker.RecordFailure()
	case OutcomeCancelled, OutcomeClientError:
		// Release active slot only; cancellation and client errors are not worker failures.
	default:
		// Unknown outcome: release active slot only without affecting breaker or latency.
	}
}

func (w *WorkerNode) decrementActiveFloorZero() {
	for {
		curr := atomic.LoadInt64(&w.ActiveRequests)
		if curr <= 0 {
			return
		}
		if atomic.CompareAndSwapInt64(&w.ActiveRequests, curr, curr-1) {
			return
		}
	}
}

// RecordKVHit increments the KV cache hits counter.
func (w *WorkerNode) RecordKVHit() {
	atomic.AddInt64(&w.KVCacheHits, 1)
}

// SetSimulatedFailure toggles mock failure injection for fault tolerance testing.
func (w *WorkerNode) SetSimulatedFailure(fail bool) {
	w.mu.Lock()
	w.simulatedFailure = fail
	w.mu.Unlock()

	if fail {
		w.Breaker.Trip()
	} else {
		w.Breaker.Reset()
	}
}

// IsSimulatedFailure returns whether failure injection is active.
func (w *WorkerNode) IsSimulatedFailure() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.simulatedFailure
}

// Ping performs a health check against the worker backend.
// When the breaker is Dead, Ping runs only if TryStartProbe grants the single
// half-open probe after the cooldown elapses. Pre-cancelled/expired contexts
// and in-flight context.Canceled errors return false without altering breaker
// state (and release any acquired probe slot preserving cooldown); timeouts
// (context.DeadlineExceeded), transport errors, and non-2xx responses record a
// failure.
func (w *WorkerNode) Ping(ctx context.Context, client *http.Client) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return false
	}

	var probeToken uint64
	isProbe := false
	if state := w.Breaker.State(); state == StateDead || state == StateHalfOpen {
		probeToken, isProbe = w.Breaker.TryStartProbe()
		if !isProbe {
			return false
		}
	}

	completed := false
	defer func() {
		if isProbe && !completed {
			w.Breaker.CancelProbe(probeToken)
		}
	}()

	onSuccess := func() {
		completed = true
		if isProbe {
			w.Breaker.RecordProbeSuccess(probeToken)
			return
		}
		w.Breaker.RecordSuccess()
	}
	onFailure := func() {
		completed = true
		if isProbe {
			w.Breaker.RecordProbeFailure(probeToken)
			return
		}
		w.Breaker.RecordFailure()
	}
	onCancel := func() {
		completed = true
		if isProbe {
			w.Breaker.CancelProbe(probeToken)
		}
	}

	if w.IsMock {
		w.mu.RLock()
		fail := w.simulatedFailure
		w.mu.RUnlock()
		if fail {
			onFailure()
			return false
		}
		onSuccess()
		return true
	}

	// Real worker health check via HTTP (trim trailing slash consistently with upstream requests).
	healthURL := strings.TrimRight(w.URL, "/") + "/health"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, healthURL, nil)
	if err != nil {
		onFailure()
		return false
	}

	resp, err := client.Do(req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		// Shutdown/caller cancellation is not evidence of an unhealthy worker;
		// timeouts (context.DeadlineExceeded) and other transport errors still count.
		if errors.Is(err, context.Canceled) {
			onCancel()
			return false
		}
		onFailure()
		return false
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		onFailure()
		return false
	}
	_ = resp.Body.Close()
	onSuccess()
	return true
}

// Snapshot returns a point-in-time worker status.
func (w *WorkerNode) Snapshot() telemetry.WorkerSnapshot {
	w.mu.RLock()
	var avgLatency float64
	if w.latencyCount > 0 {
		avgLatency = w.latencySum / float64(w.latencyCount)
	}
	w.mu.RUnlock()

	totalReq := atomic.LoadInt64(&w.TotalRequests)
	kvHits := atomic.LoadInt64(&w.KVCacheHits)
	var kvRatio float64
	if totalReq > 0 {
		kvRatio = float64(kvHits) / float64(totalReq)
	}

	state := w.Breaker.State()

	return telemetry.WorkerSnapshot{
		ID:               w.WorkerID,
		URL:              w.URL,
		State:            string(state),
		ActiveRequests:   atomic.LoadInt64(&w.ActiveRequests),
		MaxConcurrent:    w.MaxConcurrent,
		TotalRequests:    totalReq,
		KVCacheHits:      kvHits,
		KVCacheHitRatio:  math.Round(kvRatio*1000) / 1000,
		AverageLatencyMs: math.Round(avgLatency*10) / 10,
		CircuitTripped:   w.Breaker.IsTripped(),
		Draining:         w.draining.Load(),
	}
}

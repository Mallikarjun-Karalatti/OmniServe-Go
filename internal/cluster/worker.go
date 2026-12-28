package cluster

import (
	"context"
	"errors"
	"math"
	"net/http"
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
	StateDead     WorkerState = "Dead"
)

// CircuitBreaker implements an adaptive circuit breaker for worker health.
type CircuitBreaker struct {
	mu                   sync.RWMutex
	state                WorkerState
	consecutiveFailures  int64
	consecutiveSuccesses int64
	failureThreshold     int64
	recoveryThreshold    int64
	lastStateChange      time.Time
}

// NewCircuitBreaker creates a circuit breaker with specified failure threshold.
func NewCircuitBreaker(failureThreshold int64) *CircuitBreaker {
	if failureThreshold <= 0 {
		failureThreshold = 5
	}
	return &CircuitBreaker{
		state:             StateHealthy,
		failureThreshold:  failureThreshold,
		recoveryThreshold: 2,
		lastStateChange:   time.Now(),
	}
}

// State returns current worker circuit state.
func (cb *CircuitBreaker) State() WorkerState {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state
}

// IsAvailable returns true if worker can accept traffic.
func (cb *CircuitBreaker) IsAvailable() bool {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state != StateDead
}

// IsTripped returns true if circuit breaker has tripped (node is marked Dead).
func (cb *CircuitBreaker) IsTripped() bool {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state == StateDead
}

// RecordSuccess records a successful execution or health check.
func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.consecutiveFailures = 0
	cb.consecutiveSuccesses++

	if cb.state != StateHealthy && cb.consecutiveSuccesses >= cb.recoveryThreshold {
		cb.state = StateHealthy
		cb.lastStateChange = time.Now()
	}
}

// RecordFailure records a timeout or execution error.
func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.consecutiveSuccesses = 0
	cb.consecutiveFailures++

	if cb.consecutiveFailures >= cb.failureThreshold {
		if cb.state != StateDead {
			cb.state = StateDead
			cb.lastStateChange = time.Now()
		}
	} else if cb.consecutiveFailures >= 2 {
		if cb.state == StateHealthy {
			cb.state = StateDegraded
			cb.lastStateChange = time.Now()
		}
	}
}

// Reset explicitly restores the breaker to healthy.
func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.state = StateHealthy
	cb.consecutiveFailures = 0
	cb.consecutiveSuccesses = 0
	cb.lastStateChange = time.Now()
}

// Trip explicitly marks the worker Dead (used for testing or administrative failover).
func (cb *CircuitBreaker) Trip() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.state = StateDead
	cb.consecutiveFailures = cb.failureThreshold
	cb.consecutiveSuccesses = 0
	cb.lastStateChange = time.Now()
}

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
	kvMu    sync.RWMutex
	kvCache map[uint64]time.Time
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

// StoreKVCache records a prefix hash in worker's KV cache.
func (w *WorkerNode) StoreKVCache(prefixHash uint64) {
	if prefixHash == 0 {
		return
	}
	w.kvMu.Lock()
	defer w.kvMu.Unlock()
	w.kvCache[prefixHash] = time.Now()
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
// Pre-cancelled/expired contexts and in-flight context.Canceled errors return false
// without altering circuit-breaker state; health-check timeouts (DeadlineExceeded),
// transport errors, and non-2xx responses record a breaker failure.
func (w *WorkerNode) Ping(ctx context.Context, client *http.Client) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return false
	}

	if w.IsMock {
		w.mu.RLock()
		fail := w.simulatedFailure
		w.mu.RUnlock()
		if fail {
			w.Breaker.RecordFailure()
			return false
		}
		w.Breaker.RecordSuccess()
		return true
	}

	// Real worker health check via HTTP
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, w.URL+"/health", nil)
	if err != nil {
		w.Breaker.RecordFailure()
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
			return false
		}
		w.Breaker.RecordFailure()
		return false
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		w.Breaker.RecordFailure()
		return false
	}
	_ = resp.Body.Close()
	w.Breaker.RecordSuccess()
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
		TotalRequests:    totalReq,
		KVCacheHits:      kvHits,
		KVCacheHitRatio:  math.Round(kvRatio*1000) / 1000,
		AverageLatencyMs: math.Round(avgLatency*10) / 10,
		CircuitTripped:   w.Breaker.IsTripped(),
		Draining:         w.draining.Load(),
	}
}

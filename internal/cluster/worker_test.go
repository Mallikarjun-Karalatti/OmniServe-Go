package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func breakerSnapshot(cb *CircuitBreaker) (WorkerState, int64, int64, time.Time) {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state, cb.consecutiveFailures, cb.consecutiveSuccesses, cb.lastStateChange
}

func TestWorkerDecActiveWithOutcomeSuccess(t *testing.T) {
	w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 16, true)

	// Move breaker to Degraded (2 failures) then verify 2 successes recover it.
	w.IncActive()
	w.DecActiveWithOutcome(0, OutcomeFailure)
	w.IncActive()
	w.DecActiveWithOutcome(0, OutcomeFailure)
	if got := w.Breaker.State(); got != StateDegraded {
		t.Fatalf("expected StateDegraded after 2 failures, got %s", got)
	}

	w.IncActive()
	w.DecActiveWithOutcome(10, OutcomeSuccess)
	w.IncActive()
	w.DecActiveWithOutcome(20, OutcomeSuccess)

	if got := w.Breaker.State(); got != StateHealthy {
		t.Fatalf("expected StateHealthy after 2 successes, got %s", got)
	}
	snap := w.Snapshot()
	if snap.ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0, got %d", snap.ActiveRequests)
	}
	if snap.AverageLatencyMs != 15 {
		t.Fatalf("expected AverageLatencyMs=15, got %v", snap.AverageLatencyMs)
	}
}

func TestWorkerDecActiveWithOutcomeFailureTransitions(t *testing.T) {
	w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 16, true)

	for i := 1; i <= 5; i++ {
		w.IncActive()
		w.DecActiveWithOutcome(50, OutcomeFailure)

		switch i {
		case 1:
			if got := w.Breaker.State(); got != StateHealthy {
				t.Fatalf("failure %d: expected StateHealthy, got %s", i, got)
			}
		case 2, 3, 4:
			if got := w.Breaker.State(); got != StateDegraded {
				t.Fatalf("failure %d: expected StateDegraded, got %s", i, got)
			}
		case 5:
			if got := w.Breaker.State(); got != StateDead {
				t.Fatalf("failure %d: expected StateDead, got %s", i, got)
			}
		}
	}

	snap := w.Snapshot()
	if snap.ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0, got %d", snap.ActiveRequests)
	}
	if snap.AverageLatencyMs != 0 {
		t.Fatalf("expected failure latency not to be recorded, got %v", snap.AverageLatencyMs)
	}
}

func TestWorkerDecActiveWithOutcomeCancelledLeavesBreakerAndLatencyUnchanged(t *testing.T) {
	t.Run("from healthy state", func(t *testing.T) {
		w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 16, true)
		beforeState, beforeFail, beforeOK, beforeChange := breakerSnapshot(w.Breaker)

		for i := 0; i < 10; i++ {
			w.IncActive()
			w.DecActiveWithOutcome(123, OutcomeCancelled)
		}

		afterState, afterFail, afterOK, afterChange := breakerSnapshot(w.Breaker)
		if afterState != beforeState || afterFail != beforeFail || afterOK != beforeOK || !afterChange.Equal(beforeChange) {
			t.Fatalf("cancellation altered healthy breaker: before=(%s,%d,%d,%v) after=(%s,%d,%d,%v)",
				beforeState, beforeFail, beforeOK, beforeChange,
				afterState, afterFail, afterOK, afterChange)
		}
		if snap := w.Snapshot(); snap.ActiveRequests != 0 || snap.AverageLatencyMs != 0 {
			t.Fatalf("expected active=0 latency=0, got active=%d latency=%v", snap.ActiveRequests, snap.AverageLatencyMs)
		}
	})

	t.Run("from degraded state with partial recovery", func(t *testing.T) {
		w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 16, true)
		// 2 failures -> Degraded; then 1 success -> consecutiveFailures=0, consecutiveSuccesses=1.
		w.IncActive()
		w.DecActiveWithOutcome(0, OutcomeFailure)
		w.IncActive()
		w.DecActiveWithOutcome(0, OutcomeFailure)
		w.IncActive()
		w.DecActiveWithOutcome(12, OutcomeSuccess)

		beforeState, beforeFail, beforeOK, beforeChange := breakerSnapshot(w.Breaker)
		if beforeState != StateDegraded || beforeOK != 1 {
			t.Fatalf("unexpected setup state: %s fail=%d ok=%d", beforeState, beforeFail, beforeOK)
		}

		for i := 0; i < 10; i++ {
			w.IncActive()
			w.DecActiveWithOutcome(99, OutcomeCancelled)
		}

		afterState, afterFail, afterOK, afterChange := breakerSnapshot(w.Breaker)
		if afterState != beforeState || afterFail != beforeFail || afterOK != beforeOK || !afterChange.Equal(beforeChange) {
			t.Fatalf("cancellation altered degraded breaker: before=(%s,%d,%d,%v) after=(%s,%d,%d,%v)",
				beforeState, beforeFail, beforeOK, beforeChange,
				afterState, afterFail, afterOK, afterChange)
		}
		if snap := w.Snapshot(); snap.ActiveRequests != 0 || snap.AverageLatencyMs != 12 {
			t.Fatalf("expected active=0 latency=12, got active=%d latency=%v", snap.ActiveRequests, snap.AverageLatencyMs)
		}
	})
}

func TestWorkerDecActiveWithOutcomeUnknownLeavesBreakerAndLatencyUnchanged(t *testing.T) {
	w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 16, true)
	beforeState, beforeFail, beforeOK, beforeChange := breakerSnapshot(w.Breaker)

	w.IncActive()
	w.DecActiveWithOutcome(42, ExecutionOutcome(99))

	afterState, afterFail, afterOK, afterChange := breakerSnapshot(w.Breaker)
	if afterState != beforeState || afterFail != beforeFail || afterOK != beforeOK || !afterChange.Equal(beforeChange) {
		t.Fatalf("unknown outcome altered breaker: before=(%s,%d,%d,%v) after=(%s,%d,%d,%v)",
			beforeState, beforeFail, beforeOK, beforeChange,
			afterState, afterFail, afterOK, afterChange)
	}
	if snap := w.Snapshot(); snap.ActiveRequests != 0 || snap.AverageLatencyMs != 0 {
		t.Fatalf("expected active=0 latency=0, got active=%d latency=%v", snap.ActiveRequests, snap.AverageLatencyMs)
	}
}

func TestWorkerDecActiveBackwardCompatibility(t *testing.T) {
	w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 16, true)

	w.IncActive()
	w.DecActive(10, true)
	if snap := w.Snapshot(); snap.ActiveRequests != 0 || snap.AverageLatencyMs != 10 {
		t.Fatalf("unexpected snapshot after success DecActive: %+v", snap)
	}

	w.IncActive()
	w.DecActive(99, false)
	_, failCount, _, _ := breakerSnapshot(w.Breaker)
	if failCount != 1 {
		t.Fatalf("expected failure count 1 after DecActive(false), got %d", failCount)
	}
	if snap := w.Snapshot(); snap.ActiveRequests != 0 || snap.AverageLatencyMs != 10 {
		t.Fatalf("expected failure latency ignored and active=0, got %+v", snap)
	}
}

func TestWorkerDecActiveFloorZeroConcurrent(t *testing.T) {
	w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 64, true)

	// Start with 0 active requests and call DecActiveWithOutcome concurrently.
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.DecActiveWithOutcome(0, OutcomeCancelled)
		}()
	}
	wg.Wait()
	if got := atomic.LoadInt64(&w.ActiveRequests); got != 0 {
		t.Fatalf("expected ActiveRequests floored at 0, got %d", got)
	}

	// Start with 5 active requests and decrement 32 times concurrently.
	for i := 0; i < 5; i++ {
		w.IncActive()
	}
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.DecActiveWithOutcome(0, OutcomeCancelled)
		}()
	}
	wg.Wait()
	if got := atomic.LoadInt64(&w.ActiveRequests); got != 0 {
		t.Fatalf("expected ActiveRequests floored at 0, got %d", got)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func assertBreakerUnchanged(t *testing.T, label string, beforeState WorkerState, beforeFail, beforeOK int64, beforeChange time.Time, cb *CircuitBreaker) {
	t.Helper()
	afterState, afterFail, afterOK, afterChange := breakerSnapshot(cb)
	if afterState != beforeState || afterFail != beforeFail || afterOK != beforeOK || !afterChange.Equal(beforeChange) {
		t.Fatalf("%s altered breaker: before=(%s,%d,%d,%v) after=(%s,%d,%d,%v)",
			label, beforeState, beforeFail, beforeOK, beforeChange,
			afterState, afterFail, afterOK, afterChange)
	}
}

func TestWorkerPingMockHealthyFailureAndCancelled(t *testing.T) {
	w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 16, true)

	// Healthy mock records success.
	if !w.Ping(context.Background(), nil) {
		t.Fatal("expected healthy mock ping to return true")
	}
	if _, failCount, okCount, _ := breakerSnapshot(w.Breaker); failCount != 0 || okCount != 1 {
		t.Fatalf("expected fail=0 ok=1, got fail=%d ok=%d", failCount, okCount)
	}

	// Pre-cancelled context on mock skips breaker update.
	beforeState, beforeFail, beforeOK, beforeChange := breakerSnapshot(w.Breaker)
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if w.Ping(cancelledCtx, nil) {
		t.Fatal("expected cancelled mock ping to return false")
	}
	assertBreakerUnchanged(t, "pre-cancelled mock ping", beforeState, beforeFail, beforeOK, beforeChange, w.Breaker)

	// Pre-expired context on mock also skips breaker update.
	expiredCtx, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	if w.Ping(expiredCtx, nil) {
		t.Fatal("expected expired mock ping to return false")
	}
	assertBreakerUnchanged(t, "pre-expired mock ping", beforeState, beforeFail, beforeOK, beforeChange, w.Breaker)

	// Nil context normalizes to background and succeeds on healthy mock.
	//nolint:staticcheck // Intentionally testing nil context normalization.
	if !w.Ping(nil, nil) {
		t.Fatal("expected nil-context mock ping to normalize and return true")
	}

	// Simulated failure on live context records breaker failure.
	w.mu.Lock()
	w.simulatedFailure = true
	w.mu.Unlock()
	if w.Ping(context.Background(), nil) {
		t.Fatal("expected failed mock ping to return false")
	}
	if _, failCount, okCount, _ := breakerSnapshot(w.Breaker); failCount != 1 || okCount != 0 {
		t.Fatalf("expected fail=1 ok=0 after mock failure, got fail=%d ok=%d", failCount, okCount)
	}
}

func TestWorkerPingHTTPSuccessAndNon2xxFailure(t *testing.T) {
	status := atomic.Int32{}
	status.Store(http.StatusOK)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(int(status.Load()))
	}))
	defer srv.Close()

	w := NewWorkerNode("Worker-1", srv.URL, 16, false)
	if !w.Ping(context.Background(), srv.Client()) {
		t.Fatal("expected 200 OK ping to return true")
	}
	if _, failCount, okCount, _ := breakerSnapshot(w.Breaker); failCount != 0 || okCount != 1 {
		t.Fatalf("expected fail=0 ok=1 after 200, got fail=%d ok=%d", failCount, okCount)
	}

	status.Store(http.StatusServiceUnavailable)
	if w.Ping(context.Background(), srv.Client()) {
		t.Fatal("expected 503 ping to return false")
	}
	if _, failCount, okCount, _ := breakerSnapshot(w.Breaker); failCount != 1 || okCount != 0 {
		t.Fatalf("expected fail=1 ok=0 after 503, got fail=%d ok=%d", failCount, okCount)
	}
}

func TestWorkerPingHTTPTransportErrorRecordsFailure(t *testing.T) {
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return nil, errors.New("connection refused")
		}),
	}
	w := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)

	if w.Ping(context.Background(), client) {
		t.Fatal("expected transport error ping to return false")
	}
	if _, failCount, _, _ := breakerSnapshot(w.Breaker); failCount != 1 {
		t.Fatalf("expected failCount=1 after transport error, got %d", failCount)
	}
}

func TestWorkerPingHTTPInFlightCancelLeavesBreakerUnchanged(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*WorkerNode)
	}{
		{
			name:  "from healthy state",
			setup: func(w *WorkerNode) {},
		},
		{
			name: "from degraded state with partial recovery",
			setup: func(w *WorkerNode) {
				w.Breaker.RecordFailure()
				w.Breaker.RecordFailure()
				w.Breaker.RecordSuccess()
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			client := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					close(started)
					<-req.Context().Done()
					return nil, req.Context().Err()
				}),
			}
			w := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
			tc.setup(w)
			beforeState, beforeFail, beforeOK, beforeChange := breakerSnapshot(w.Breaker)

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan bool, 1)
			go func() {
				done <- w.Ping(ctx, client)
			}()

			select {
			case <-started:
			case <-time.After(time.Second):
				cancel()
				t.Fatal("ping request never started")
			}
			cancel()

			select {
			case ok := <-done:
				if ok {
					t.Fatal("expected cancelled ping to return false")
				}
			case <-time.After(time.Second):
				t.Fatal("ping did not return promptly after cancellation")
			}

			assertBreakerUnchanged(t, "in-flight cancel", beforeState, beforeFail, beforeOK, beforeChange, w.Breaker)
		})
	}
}

func TestWorkerPingHTTPDeadlineExceededRecordsFailure(t *testing.T) {
	started := make(chan struct{})
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			close(started)
			<-req.Context().Done()
			return nil, req.Context().Err()
		}),
	}
	w := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()

	done := make(chan bool, 1)
	go func() {
		done <- w.Ping(ctx, client)
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("ping request never entered RoundTrip before timeout")
	}

	select {
	case ok := <-done:
		if ok {
			t.Fatal("expected timed-out ping to return false")
		}
	case <-time.After(time.Second):
		t.Fatal("ping did not return promptly after deadline exceeded")
	}
	if _, failCount, _, _ := breakerSnapshot(w.Breaker); failCount != 1 {
		t.Fatalf("expected failCount=1 after DeadlineExceeded timeout, got %d", failCount)
	}
}

func TestWorkerDecActiveWithOutcomeClientError(t *testing.T) {
	w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 16, true)
	w.Breaker.RecordFailure()
	w.Breaker.RecordFailure()
	w.Breaker.RecordSuccess()

	beforeState, beforeFail, beforeOK, beforeChange := breakerSnapshot(w.Breaker)
	w.IncActive()
	w.DecActiveWithOutcome(77, OutcomeClientError)

	assertBreakerUnchanged(t, "OutcomeClientError", beforeState, beforeFail, beforeOK, beforeChange, w.Breaker)
	if snap := w.Snapshot(); snap.ActiveRequests != 0 || snap.AverageLatencyMs != 0 {
		t.Fatalf("expected active=0 latency=0 after OutcomeClientError, got %+v", snap)
	}
}

func TestWorkerTryIncActiveAndHasCapacity(t *testing.T) {
	w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 2, true)
	if !w.HasCapacity() {
		t.Fatal("expected worker to have capacity initially")
	}
	if !w.TryIncActive() || !w.TryIncActive() {
		t.Fatal("expected first two TryIncActive calls to succeed")
	}
	if w.HasCapacity() {
		t.Fatal("expected HasCapacity=false at MaxConcurrent")
	}
	if w.TryIncActive() {
		t.Fatal("expected third TryIncActive call to fail at MaxConcurrent")
	}
	if snap := w.Snapshot(); snap.ActiveRequests != 2 || snap.TotalRequests != 2 {
		t.Fatalf("expected active=2 total=2, got %+v", snap)
	}

	w.DecActiveWithOutcome(10, OutcomeSuccess)
	if !w.HasCapacity() || !w.TryIncActive() {
		t.Fatal("expected capacity after releasing one slot")
	}
	if snap := w.Snapshot(); snap.ActiveRequests != 2 || snap.TotalRequests != 3 {
		t.Fatalf("expected active=2 total=3, got %+v", snap)
	}

	// Non-positive MaxConcurrent represents unlimited concurrency.
	for _, unlimited := range []int64{0, -1} {
		u := &WorkerNode{WorkerID: "U", MaxConcurrent: unlimited, Breaker: NewCircuitBreaker(5)}
		if !u.HasCapacity() || !u.TryIncActive() || !u.TryIncActive() {
			t.Fatalf("expected unlimited worker (MaxConcurrent=%d) to accept calls", unlimited)
		}
	}
}

func TestWorkerTryIncActiveConcurrentNeverOversubscribes(t *testing.T) {
	const limit = int64(4)
	const callers = 64
	w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", limit, true)

	start := make(chan struct{})
	var acquired atomic.Int64
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			<-start
			if w.TryIncActive() {
				acquired.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := acquired.Load(); got != limit {
		t.Fatalf("expected exactly %d acquired slots, got %d", limit, got)
	}
	if snap := w.Snapshot(); snap.ActiveRequests != limit || snap.TotalRequests != limit {
		t.Fatalf("expected active=total=%d, got %+v", limit, snap)
	}
	for i := int64(0); i < limit; i++ {
		w.DecActiveWithOutcome(1, OutcomeSuccess)
	}
	if snap := w.Snapshot(); snap.ActiveRequests != 0 {
		t.Fatalf("expected active=0 after releases, got %d", snap.ActiveRequests)
	}
}

func TestWorkerDrainingIndependentOfBreakerAndSerializedInSnapshot(t *testing.T) {
	w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 16, true)
	if w.IsDraining() || w.Snapshot().Draining {
		t.Fatal("expected draining=false by default")
	}

	// JSON serialization must always emit explicit "draining":false/true (no omitempty).
	rawFalse, err := json.Marshal(w.Snapshot())
	if err != nil {
		t.Fatalf("marshal snapshot false: %v", err)
	}
	if !strings.Contains(string(rawFalse), `"draining":false`) {
		t.Fatalf("expected explicit draining:false in snapshot JSON, got %s", string(rawFalse))
	}

	w.SetDraining(true)
	if !w.IsDraining() || !w.Snapshot().Draining {
		t.Fatal("expected draining=true after SetDraining(true)")
	}
	rawTrue, err := json.Marshal(w.Snapshot())
	if err != nil {
		t.Fatalf("marshal snapshot true: %v", err)
	}
	if !strings.Contains(string(rawTrue), `"draining":true`) {
		t.Fatalf("expected explicit draining:true in snapshot JSON, got %s", string(rawTrue))
	}

	// Breaker operations and Ping must never clear draining.
	w.Breaker.RecordFailure()
	w.Breaker.RecordFailure()
	if !w.IsDraining() || w.Breaker.State() != StateDegraded {
		t.Fatalf("expected degraded+draining, got state=%s draining=%v", w.Breaker.State(), w.IsDraining())
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w.Breaker.nowFunc = func() time.Time { return now }
	w.Breaker.Trip()
	if !w.IsDraining() || w.Breaker.State() != StateDead {
		t.Fatalf("expected dead+draining, got state=%s draining=%v", w.Breaker.State(), w.IsDraining())
	}
	now = now.Add(defaultOpenTimeout)
	if !w.Ping(context.Background(), http.DefaultClient) || !w.IsDraining() {
		t.Fatal("expected mock Ping after half-open cooldown to preserve draining=true")
	}
	w.SetSimulatedFailure(false)
	if !w.IsDraining() || w.Breaker.State() != StateHealthy {
		t.Fatalf("expected SetSimulatedFailure(false) to preserve draining=true, got state=%s draining=%v",
			w.Breaker.State(), w.IsDraining())
	}

	// Undraining must NOT reset a dead breaker back to healthy.
	w.Breaker.Trip()
	w.SetDraining(false)
	if w.IsDraining() {
		t.Fatal("expected draining=false after undrain")
	}
	if w.Breaker.State() != StateDead {
		t.Fatalf("expected breaker to remain StateDead after undraining, got %s", w.Breaker.State())
	}
}

func TestCircuitBreakerHalfOpenSingleProbeAndLateOutcomes(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}
	readNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	cb := NewCircuitBreaker(3)
	cb.nowFunc = readNow
	cb.SetOpenTimeout(10 * time.Second)

	cb.Trip()
	if cb.IsAvailable() {
		t.Fatal("expected Dead breaker unavailable for ordinary traffic")
	}

	// Before cooldown elapses, probe must be denied.
	advance(9 * time.Second)
	if tok, ok := cb.TryStartProbe(); ok || tok != 0 {
		t.Fatalf("expected probe denied before cooldown, got tok=%d ok=%v", tok, ok)
	}

	// At cooldown, concurrent callers must yield exactly one probe owner.
	advance(1 * time.Second)
	const callers = 16
	start := make(chan struct{})
	var won atomic.Int64
	var token atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			<-start
			if tok, ok := cb.TryStartProbe(); ok {
				won.Add(1)
				token.Store(tok)
			}
		}()
	}
	close(start)
	wg.Wait()

	if won.Load() != 1 {
		t.Fatalf("expected exactly 1 probe winner, got %d", won.Load())
	}
	if cb.State() != StateHalfOpen || cb.IsAvailable() {
		t.Fatalf("expected HalfOpen and unavailable to ordinary traffic, got state=%s avail=%v", cb.State(), cb.IsAvailable())
	}

	// Late ordinary RecordSuccess and RecordFailure must NOT disturb HalfOpen probe.
	cb.RecordSuccess()
	cb.RecordFailure()
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected late ordinary outcomes ignored during HalfOpen, got %s", cb.State())
	}

	// Stale/wrong token cannot complete probe.
	badToken := token.Load() + 99
	if cb.RecordProbeSuccess(badToken) || cb.RecordProbeFailure(badToken) || cb.CancelProbe(badToken) {
		t.Fatal("expected wrong probe token rejected")
	}

	// CancelProbe must return to Dead WITHOUT resetting the original openedAt cooldown.
	advance(5 * time.Second)
	if !cb.CancelProbe(token.Load()) {
		t.Fatal("expected CancelProbe to succeed for owner token")
	}
	if cb.State() != StateDead {
		t.Fatalf("expected Dead after CancelProbe, got %s", cb.State())
	}
	// Duplicate completion after cancel must fail.
	if cb.RecordProbeSuccess(token.Load()) {
		t.Fatal("expected duplicate completion rejected after CancelProbe")
	}

	// Original cooldown already elapsed, so a new probe is immediately permitted.
	tok2, ok := cb.TryStartProbe()
	if !ok || tok2 == token.Load() {
		t.Fatalf("expected immediate re-probe with new token after CancelProbe, got tok=%d ok=%v", tok2, ok)
	}

	// Failed probe must return to Dead AND start a fresh 10s cooldown.
	if !cb.RecordProbeFailure(tok2) {
		t.Fatal("expected RecordProbeFailure to succeed")
	}
	if cb.State() != StateDead {
		t.Fatalf("expected Dead after failed probe, got %s", cb.State())
	}
	advance(9 * time.Second)
	if _, ok := cb.TryStartProbe(); ok {
		t.Fatal("expected probe denied during fresh cooldown after failed probe")
	}

	// One successful probe immediately restores Healthy (recoveryThreshold=2 not required).
	advance(1 * time.Second)
	tok3, ok := cb.TryStartProbe()
	if !ok {
		t.Fatal("expected probe allowed after fresh cooldown")
	}
	if !cb.RecordProbeSuccess(tok3) {
		t.Fatal("expected RecordProbeSuccess to succeed")
	}
	if cb.State() != StateHealthy || !cb.IsAvailable() {
		t.Fatalf("expected single successful probe to restore Healthy, got %s", cb.State())
	}

	// Late RecordSuccess/RecordFailure while Dead must also be ignored.
	cb.Trip()
	beforeOpened := cb.openedAt
	advance(3 * time.Second)
	cb.RecordSuccess()
	cb.RecordFailure()
	if cb.State() != StateDead || !cb.openedAt.Equal(beforeOpened) {
		t.Fatalf("expected late ordinary outcomes ignored while Dead, got state=%s openedAt=%v want=%v",
			cb.State(), cb.openedAt, beforeOpened)
	}
}

func TestCircuitBreakerTTLAndSuccessOrdering(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cb := NewCircuitBreaker(3)
	cb.nowFunc = func() time.Time { return now }
	cb.SetOpenTimeout(5 * time.Second)

	// TTL=0 disabled.
	now = now.Add(time.Hour)
	if cb.ExpireIfStale(0) {
		t.Fatal("expected TTL=0 disabled")
	}
	if cb.State() != StateHealthy {
		t.Fatalf("expected Healthy, got %s", cb.State())
	}

	// Reset refreshes lastHealthy; positive TTL expires only after ttl elapses.
	cb.Reset()
	now = now.Add(30 * time.Second)
	if cb.ExpireIfStale(30 * time.Second) {
		t.Fatal("expected not expired at exact TTL boundary")
	}
	now = now.Add(time.Millisecond)
	if !cb.ExpireIfStale(30 * time.Second) {
		t.Fatal("expected expired past TTL")
	}
	if cb.State() != StateDead {
		t.Fatalf("expected Dead after TTL expiration, got %s", cb.State())
	}

	// Repeated TTL sweep must NOT bypass HalfOpen or reset Dead cooldown.
	opened := cb.openedAt
	now = now.Add(6 * time.Second)
	if cb.ExpireIfStale(1 * time.Second) {
		t.Fatal("expected TTL sweep ignored while Dead")
	}
	if !cb.openedAt.Equal(opened) {
		t.Fatal("expected TTL sweep not to reset openedAt")
	}
	tok, ok := cb.TryStartProbe()
	if !ok {
		t.Fatal("expected probe allowed after cooldown")
	}
	if cb.ExpireIfStale(1 * time.Second) {
		t.Fatal("expected TTL sweep ignored while HalfOpen")
	}
	if !cb.RecordProbeSuccess(tok) {
		t.Fatal("expected probe success")
	}
	// Fresh probe success updated lastHealthy, so immediate TTL check must keep Healthy.
	if cb.ExpireIfStale(10*time.Second) || cb.State() != StateHealthy {
		t.Fatalf("expected fresh probe success protected from immediate TTL expiry, got %s", cb.State())
	}
}

func TestWorkerPingTrailingSlashAndHalfOpenCancellation(t *testing.T) {
	var gotPath string
	var status int = http.StatusOK
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		s := status
		mu.Unlock()
		w.WriteHeader(s)
	}))
	defer srv.Close()

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w := NewWorkerNode("Worker-1", srv.URL+"/", 8, false)
	w.Breaker.nowFunc = func() time.Time { return now }
	w.Breaker.SetOpenTimeout(5 * time.Second)

	if !w.Ping(context.Background(), srv.Client()) {
		t.Fatal("expected ping success")
	}
	mu.Lock()
	path := gotPath
	mu.Unlock()
	if path != "/health" {
		t.Fatalf("expected normalized /health path, got %q", path)
	}

	// Trip breaker and verify cancelled probe preserves original cooldown.
	w.Breaker.Trip()
	origOpened := w.Breaker.openedAt
	now = now.Add(5 * time.Second)

	cancelRT := &blockingPingRoundTripper{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	cancelClient := &http.Client{Transport: cancelRT}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan bool, 1)
	go func() { done <- w.Ping(ctx, cancelClient) }()

	<-cancelRT.started
	cancel()
	close(cancelRT.release)

	if ok := <-done; ok {
		t.Fatal("expected cancelled probe to return false")
	}
	if w.Breaker.State() != StateDead || !w.Breaker.openedAt.Equal(origOpened) || w.Breaker.probeInFlight {
		t.Fatalf("expected Dead with preserved openedAt and no probeInFlight, got state=%s opened=%v inFlight=%v",
			w.Breaker.State(), w.Breaker.openedAt, w.Breaker.probeInFlight)
	}

	// Subsequent live probe succeeds in one shot and restores Healthy.
	if !w.Ping(context.Background(), srv.Client()) {
		t.Fatal("expected live probe to succeed immediately after cancelled probe")
	}
	if w.Breaker.State() != StateHealthy {
		t.Fatalf("expected Healthy after probe success, got %s", w.Breaker.State())
	}
}

type blockingPingRoundTripper struct {
	started chan struct{}
	release chan struct{}
}

func (b *blockingPingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	close(b.started)
	<-req.Context().Done()
	<-b.release
	return nil, req.Context().Err()
}

func TestWorkerKVCacheBoundedEvictionAndConcurrency(t *testing.T) {
	w := NewWorkerNode("Worker-KV", "http://127.0.0.1:9001", 8, true)
	// Insert past defaultMaxKVCacheEntries (10,000) and verify FIFO eviction + cap.
	const total = defaultMaxKVCacheEntries + 250
	for i := 1; i <= total; i++ {
		w.StoreKVCache(uint64(i))
	}

	// Re-storing an existing entry must not evict another key.
	w.StoreKVCache(uint64(total))

	w.kvMu.RLock()
	size := len(w.kvCache)
	orderLen := len(w.kvOrder)
	w.kvMu.RUnlock()

	if size != defaultMaxKVCacheEntries || orderLen != defaultMaxKVCacheEntries {
		t.Fatalf("expected bounded cache size=%d orderLen=%d, got size=%d orderLen=%d",
			defaultMaxKVCacheEntries, defaultMaxKVCacheEntries, size, orderLen)
	}
	if w.CheckKVCache(1) || w.CheckKVCache(250) {
		t.Fatal("expected oldest evicted keys to be absent")
	}
	if !w.CheckKVCache(251) || !w.CheckKVCache(total) {
		t.Fatal("expected newest retained keys to be present")
	}

	// Concurrent reads and writes must stay bounded and race-free.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			base := uint64(id*5000 + 100000)
			for i := uint64(0); i < 500; i++ {
				w.StoreKVCache(base + i)
				_ = w.CheckKVCache(base + i)
			}
		}(g)
	}
	wg.Wait()

	w.kvMu.RLock()
	finalSize := len(w.kvCache)
	w.kvMu.RUnlock()
	if finalSize > defaultMaxKVCacheEntries {
		t.Fatalf("expected final cache size <= %d, got %d", defaultMaxKVCacheEntries, finalSize)
	}
}

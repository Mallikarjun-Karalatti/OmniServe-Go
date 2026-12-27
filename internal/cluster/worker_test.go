package cluster

import (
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

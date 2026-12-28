package scheduler

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"omniserve/internal/telemetry"
)

func TestBoundedQueuePopCancelNoGoroutineLeak(t *testing.T) {
	q := NewBoundedQueue(16, nil)

	// Allow runtime background goroutines to settle before capturing baseline.
	runtime.Gosched()
	baseline := runtime.NumGoroutine()

	const iterations = 200
	for i := 0; i < iterations; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Microsecond)
		req, err := q.Pop(ctx)
		cancel()

		if req != nil {
			t.Fatalf("expected nil request on empty queue, got %v", req)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
	}

	// Verify waiters list is completely cleaned up as well.
	q.mu.Lock()
	waiterCount := q.waiters.Len()
	q.mu.Unlock()
	if waiterCount != 0 {
		t.Fatalf("expected 0 remaining waiters after cancellations, got %d", waiterCount)
	}

	runtime.Gosched()
	after := runtime.NumGoroutine()
	if after > baseline+2 {
		t.Fatalf("goroutine leak detected: baseline=%d after=%d (iterations=%d)", baseline, after, iterations)
	}
}

func TestBoundedQueuePopAlreadyCancelled(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	q := NewBoundedQueue(4, metrics)

	if err := q.Push(&Request{ID: "req-1", Priority: 1}); err != nil {
		t.Fatalf("unexpected push error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	req, err := q.Pop(ctx)
	if req != nil {
		t.Fatalf("expected nil request with cancelled context, got %v", req)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if q.Len() != 1 {
		t.Fatalf("expected item to remain queued, got len=%d", q.Len())
	}
	if depth := metrics.Snapshot().QueueDepth; depth != 1 {
		t.Fatalf("expected QueueDepth=1, got %d", depth)
	}
}

func TestBoundedQueuePopCancelDoesNotSwallowWakeup(t *testing.T) {
	// Deterministic check: waiter A cancels before Push, waiter B still receives item.
	q := NewBoundedQueue(4, nil)

	ctxA, cancelA := context.WithCancel(context.Background())
	errChA := make(chan error, 1)
	go func() {
		_, err := q.Pop(ctxA)
		errChA <- err
	}()

	waitForWaiters(t, q, 1)

	ctxB, cancelB := context.WithTimeout(context.Background(), time.Second)
	defer cancelB()
	resChB := make(chan *Request, 1)
	errChB := make(chan error, 1)
	go func() {
		req, err := q.Pop(ctxB)
		resChB <- req
		errChB <- err
	}()

	waitForWaiters(t, q, 2)

	cancelA()
	if err := <-errChA; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected waiter A to fail with context.Canceled, got %v", err)
	}

	want := &Request{ID: "live-item"}
	if err := q.Push(want); err != nil {
		t.Fatalf("unexpected push error: %v", err)
	}

	if err := <-errChB; err != nil {
		t.Fatalf("expected waiter B to succeed, got %v", err)
	}
	if got := <-resChB; got != want {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

func TestBoundedQueuePopCancelRaceWithPushNoLostWakeup(t *testing.T) {
	// Stress the handoff where a waiter cancels concurrently with Push while another waiter is live.
	const rounds = 500
	for i := 0; i < rounds; i++ {
		q := NewBoundedQueue(4, nil)

		ctxA, cancelA := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			req, err := q.Pop(ctxA)
			if err == nil && req != nil {
				// If A happened to win before cancellation, re-push so B can still complete.
				_ = q.Push(req)
			}
		}()

		waitForWaiters(t, q, 1)

		ctxB, cancelB := context.WithTimeout(context.Background(), 2*time.Second)
		var gotB atomic.Pointer[Request]
		var errB atomic.Value
		go func() {
			defer wg.Done()
			req, err := q.Pop(ctxB)
			if err != nil {
				errB.Store(err)
				return
			}
			gotB.Store(req)
		}()

		waitForWaiters(t, q, 2)

		// Cancel A and Push concurrently.
		var triggerWG sync.WaitGroup
		triggerWG.Add(2)
		go func() {
			defer triggerWG.Done()
			cancelA()
		}()
		go func() {
			defer triggerWG.Done()
			_ = q.Push(&Request{ID: fmt.Sprintf("item-%d", i)})
		}()
		triggerWG.Wait()
		wg.Wait()
		cancelB()

		if v := errB.Load(); v != nil {
			t.Fatalf("round %d: waiter B failed: %v", i, v)
		}
		if gotB.Load() == nil {
			t.Fatalf("round %d: waiter B received nil request", i)
		}
	}
}

func TestBoundedQueuePopPriorityAndFIFO(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	q := NewBoundedQueue(10, metrics)

	t0 := time.Now()
	inputs := []*Request{
		{ID: "low-1", Priority: 1, ArrivalTime: t0},
		{ID: "high-1", Priority: 10, ArrivalTime: t0.Add(1 * time.Millisecond)},
		{ID: "low-2", Priority: 1, ArrivalTime: t0.Add(2 * time.Millisecond)},
		{ID: "high-2", Priority: 10, ArrivalTime: t0.Add(3 * time.Millisecond)},
		{ID: "mid-1", Priority: 5, ArrivalTime: t0.Add(4 * time.Millisecond)},
	}
	for _, r := range inputs {
		if err := q.Push(r); err != nil {
			t.Fatalf("push %s failed: %v", r.ID, err)
		}
	}

	wantOrder := []string{"high-1", "high-2", "mid-1", "low-1", "low-2"}
	for _, wantID := range wantOrder {
		got, err := q.Pop(context.Background())
		if err != nil {
			t.Fatalf("pop failed for %s: %v", wantID, err)
		}
		if got.ID != wantID {
			t.Fatalf("expected %s, got %s", wantID, got.ID)
		}
	}

	if depth := metrics.Snapshot().QueueDepth; depth != 0 {
		t.Fatalf("expected QueueDepth=0, got %d", depth)
	}
}

func TestBoundedQueueCloseDrainsAndWakesAllWaiters(t *testing.T) {
	t.Run("drains existing items then returns ErrQueueClosed", func(t *testing.T) {
		q := NewBoundedQueue(4, nil)
		_ = q.Push(&Request{ID: "r1", Priority: 1})
		_ = q.Push(&Request{ID: "r2", Priority: 2})
		q.Close()

		got1, err := q.Pop(context.Background())
		if err != nil || got1.ID != "r2" {
			t.Fatalf("expected r2, got %v (err=%v)", got1, err)
		}
		got2, err := q.Pop(context.Background())
		if err != nil || got2.ID != "r1" {
			t.Fatalf("expected r1, got %v (err=%v)", got2, err)
		}
		got3, err := q.Pop(context.Background())
		if got3 != nil || !errors.Is(err, ErrQueueClosed) {
			t.Fatalf("expected ErrQueueClosed, got req=%v err=%v", got3, err)
		}
	})

	t.Run("wakes all blocked waiters", func(t *testing.T) {
		q := NewBoundedQueue(4, nil)
		const numWaiters = 8
		errCh := make(chan error, numWaiters)

		for i := 0; i < numWaiters; i++ {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_, err := q.Pop(ctx)
				errCh <- err
			}()
		}

		waitForWaiters(t, q, numWaiters)
		q.Close()

		for i := 0; i < numWaiters; i++ {
			if err := <-errCh; !errors.Is(err, ErrQueueClosed) {
				t.Fatalf("waiter %d expected ErrQueueClosed, got %v", i, err)
			}
		}
	})
}

func TestBoundedQueueConcurrentProducersConsumersAndCancels(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	q := NewBoundedQueue(64, metrics)

	const totalItems = 1000
	var produced atomic.Int64
	var consumed atomic.Int64
	var seenMu sync.Mutex
	seen := make(map[string]bool, totalItems)

	var prodWG sync.WaitGroup
	for p := 0; p < 4; p++ {
		prodWG.Add(1)
		go func(pid int) {
			defer prodWG.Done()
			for i := 0; i < totalItems/4; i++ {
				req := &Request{ID: fmt.Sprintf("p%d-%d", pid, i), Priority: i % 5}
				for {
					if err := q.Push(req); err == nil {
						produced.Add(1)
						break
					}
					runtime.Gosched()
				}
			}
		}(p)
	}

	var consWG sync.WaitGroup
	for c := 0; c < 6; c++ {
		consWG.Add(1)
		go func(cid int) {
			defer consWG.Done()
			for {
				timeout := 500 * time.Microsecond
				if cid%2 == 0 {
					timeout = 10 * time.Millisecond
				}
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				req, err := q.Pop(ctx)
				cancel()

				if errors.Is(err, ErrQueueClosed) {
					return
				}
				if errors.Is(err, context.DeadlineExceeded) {
					continue
				}
				if err != nil {
					t.Errorf("unexpected pop error: %v", err)
					return
				}

				seenMu.Lock()
				if seen[req.ID] {
					t.Errorf("duplicate item popped: %s", req.ID)
				}
				seen[req.ID] = true
				seenMu.Unlock()
				consumed.Add(1)
			}
		}(c)
	}

	prodWG.Wait()
	q.Close()
	consWG.Wait()

	if produced.Load() != totalItems {
		t.Fatalf("expected %d produced, got %d", totalItems, produced.Load())
	}
	if consumed.Load() != totalItems {
		t.Fatalf("expected %d consumed, got %d", totalItems, consumed.Load())
	}
	if depth := metrics.Snapshot().QueueDepth; depth != 0 {
		t.Fatalf("expected final QueueDepth=0, got %d", depth)
	}
}

func waitForWaiters(t *testing.T, q *BoundedQueue, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		q.mu.Lock()
		n := q.waiters.Len()
		q.mu.Unlock()
		if n >= want {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("timed out waiting for %d queued waiters", want)
}

func TestBoundedQueuePopNowaitDrainsAfterClose(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	q := NewBoundedQueue(10, metrics)

	t0 := time.Now()
	inputs := []*Request{
		{ID: "low-1", Priority: 1, ArrivalTime: t0},
		{ID: "high-1", Priority: 10, ArrivalTime: t0.Add(1 * time.Millisecond)},
		{ID: "low-2", Priority: 1, ArrivalTime: t0.Add(2 * time.Millisecond)},
		{ID: "high-2", Priority: 10, ArrivalTime: t0.Add(3 * time.Millisecond)},
		{ID: "mid-1", Priority: 5, ArrivalTime: t0.Add(4 * time.Millisecond)},
	}
	for _, r := range inputs {
		if err := q.Push(r); err != nil {
			t.Fatalf("push %s failed: %v", r.ID, err)
		}
	}

	q.Close()

	// Push after Close must still fail with ErrQueueClosed.
	if err := q.Push(&Request{ID: "rejected"}); !errors.Is(err, ErrQueueClosed) {
		t.Fatalf("expected ErrQueueClosed after Close, got %v", err)
	}

	wantOrder := []string{"high-1", "high-2", "mid-1", "low-1", "low-2"}
	for _, wantID := range wantOrder {
		got := q.PopNowait()
		if got == nil {
			t.Fatalf("expected %s, got nil", wantID)
		}
		if got.ID != wantID {
			t.Fatalf("expected %s, got %s", wantID, got.ID)
		}
	}

	if got := q.PopNowait(); got != nil {
		t.Fatalf("expected nil once drained, got %v", got)
	}
	if depth := metrics.Snapshot().QueueDepth; depth != 0 {
		t.Fatalf("expected QueueDepth=0 after draining closed queue, got %d", depth)
	}
}

func TestBoundedQueueNonPositiveCapacityNormalizedToOne(t *testing.T) {
	for _, capVal := range []int{0, -1, -100} {
		q := NewBoundedQueue(capVal, nil)
		if q.Capacity() != 1 {
			t.Fatalf("NewBoundedQueue(%d).Capacity() = %d, want 1", capVal, q.Capacity())
		}
		if err := q.Push(&Request{ID: "first"}); err != nil {
			t.Fatalf("cap=%d expected first Push to succeed, got %v", capVal, err)
		}
		if err := q.Push(&Request{ID: "second"}); !errors.Is(err, ErrQueueFull) {
			t.Fatalf("cap=%d expected second Push to return ErrQueueFull, got %v", capVal, err)
		}
		if got := q.PopNowait(); got == nil || got.ID != "first" {
			t.Fatalf("cap=%d expected first item popped, got %v", capVal, got)
		}
		if q.Len() != 0 {
			t.Fatalf("cap=%d expected empty queue, got %d", capVal, q.Len())
		}
	}
}

func TestBoundedQueueCloseIdempotentAndClosesNotify(t *testing.T) {
	q := NewBoundedQueue(4, nil)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			q.Close()
		}()
	}
	wg.Wait()

	// Repeated Close must remain a no-op.
	q.Close()

	select {
	case _, ok := <-q.Notify():
		if ok {
			t.Fatal("expected Notify channel to be closed after Close")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for closed Notify channel")
	}
}

func TestBoundedQueueCloseWithBufferedNotify(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	q := NewBoundedQueue(4, metrics)

	want := &Request{ID: "buffered-item", Priority: 1}
	if err := q.Push(want); err != nil {
		t.Fatalf("push failed: %v", err)
	}

	q.Close()

	// First receive delivers the buffered push notification.
	select {
	case _, ok := <-q.Notify():
		if !ok {
			t.Fatal("expected buffered notification before closed signal")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out reading buffered notification")
	}

	// Draining via PopNowait still yields the queued item.
	got := q.PopNowait()
	if got != want {
		t.Fatalf("expected %v, got %v", want, got)
	}

	// Next receive observes the closed channel.
	select {
	case _, ok := <-q.Notify():
		if ok {
			t.Fatal("expected Notify channel to be closed after buffered notification")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out reading closed Notify signal")
	}

	if q.PopNowait() != nil {
		t.Fatal("expected nil after queue drained")
	}
	if depth := metrics.Snapshot().QueueDepth; depth != 0 {
		t.Fatalf("expected QueueDepth=0, got %d", depth)
	}
}

func TestBoundedQueuePushRejectsCancelledAndExpired(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	q := NewBoundedQueue(1, metrics)

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := q.Push(&Request{ID: "pre-cancelled", Context: cancelledCtx}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	expiredCtx, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	if err := q.Push(&Request{ID: "pre-expired", Context: expiredCtx}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}

	if q.Len() != 0 {
		t.Fatalf("expected empty queue, got len=%d", q.Len())
	}
	snap := metrics.Snapshot()
	if snap.QueueDepth != 0 || snap.DroppedRequests != 0 {
		t.Fatalf("expected QueueDepth=0 DroppedRequests=0, got depth=%d dropped=%d", snap.QueueDepth, snap.DroppedRequests)
	}

	// Fill queue to capacity; an expired request should still be rejected with DeadlineExceeded (not ErrQueueFull).
	if err := q.Push(&Request{ID: "live-fill", Context: context.Background()}); err != nil {
		t.Fatalf("push live-fill failed: %v", err)
	}
	if err := q.Push(&Request{ID: "expired-on-full", Context: expiredCtx}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded even on full queue, got %v", err)
	}
	if dropped := metrics.Snapshot().DroppedRequests; dropped != 0 {
		t.Fatalf("expected DroppedRequests=0 for expired rejection, got %d", dropped)
	}
}

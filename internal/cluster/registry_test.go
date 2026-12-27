package cluster

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"omniserve/internal/router"
	"omniserve/internal/scheduler"
	"omniserve/internal/telemetry"
)

func newTestRegistry(mock bool) (*ClusterRegistry, *WorkerNode, *telemetry.MetricsCollector) {
	metrics := telemetry.NewMetricsCollector()
	ring := router.NewHashRing(16)
	reg := NewClusterRegistry(ring, metrics)
	worker := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 64, mock)
	reg.RegisterWorker(worker)
	return reg, worker, metrics
}

func TestComposeExecutionContext(t *testing.T) {
	reqKey := struct{ name string }{"req-trace"}
	batchCtx, cancelBatch := context.WithCancel(context.Background())
	reqCtx := context.WithValue(context.Background(), reqKey, "trace-123")

	execCtx, cleanup := composeExecutionContext(batchCtx, reqCtx)
	defer cleanup()

	if got := execCtx.Value(reqKey); got != "trace-123" {
		t.Fatalf("expected request context value trace-123, got %v", got)
	}
	if execCtx.Err() != nil {
		t.Fatalf("expected live execCtx, got %v", execCtx.Err())
	}

	cancelBatch()
	select {
	case <-execCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("batch context cancellation did not propagate to execCtx")
	}

	nilExec, nilCleanup := composeExecutionContext(nil, nil)
	defer nilCleanup()
	if nilExec.Err() != nil {
		t.Fatalf("expected normalized background context to be live, got %v", nilExec.Err())
	}
}

func TestExecuteRequestNilRequestSafe(t *testing.T) {
	reg, _, metrics := newTestRegistry(true)
	reg.ExecuteRequest(context.Background(), nil)

	snap := metrics.Snapshot()
	if snap.ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0, got %d", snap.ActiveRequests)
	}
}

func TestExecuteRequestNilResponseChan(t *testing.T) {
	reg, worker, metrics := newTestRegistry(true)
	metrics.IncActiveRequests()

	req := &scheduler.Request{
		ID:        "nil-chan",
		Context:   context.Background(),
		MaxTokens: 2,
	}
	reg.ExecuteRequest(context.Background(), req)

	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
		t.Fatalf("expected ActiveRequests=0 SuccessfulRequests=0, got active=%d ok=%d",
			snap.ActiveRequests, snap.SuccessfulRequests)
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 || ws.TotalRequests != 0 {
		t.Fatalf("expected worker untouched for nil ResponseChan, got %+v", ws)
	}

	// Direct call guard as well.
	if err := reg.simulateMockInference(context.Background(), worker, req, time.Now(), false); !errors.Is(err, ErrNilResponseChan) {
		t.Fatalf("expected ErrNilResponseChan from simulateMockInference, got %v", err)
	}
}

func TestExecuteRequestWorkerSelectionFailure(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	ring := router.NewHashRing(16)
	reg := NewClusterRegistry(ring, metrics)

	req := &scheduler.Request{
		ID:           "no-worker",
		ResponseChan: make(chan scheduler.StreamChunk, 1),
		Context:      context.Background(),
		MaxTokens:    2,
	}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), req)

	chunk, ok := <-req.ResponseChan
	if !ok || !chunk.IsLast || !errors.Is(chunk.Err, ErrNoAvailableWorkers) {
		t.Fatalf("expected ErrNoAvailableWorkers terminal chunk, got ok=%v chunk=%+v", ok, chunk)
	}
	if _, ok := <-req.ResponseChan; ok {
		t.Fatal("expected ResponseChan to be closed")
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
		t.Fatalf("unexpected metrics after selection failure: active=%d ok=%d",
			snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestMockSuccess(t *testing.T) {
	reg, worker, metrics := newTestRegistry(true)
	req := &scheduler.Request{
		ID:           "mock-ok",
		ResponseChan: make(chan scheduler.StreamChunk, 8),
		Context:      context.Background(),
		MaxTokens:    3,
	}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), req)

	var chunks []scheduler.StreamChunk
	for ch := range req.ResponseChan {
		chunks = append(chunks, ch)
	}
	if len(chunks) != 3 {
		t.Fatalf("expected 3 chunks, got %d", len(chunks))
	}
	if !chunks[len(chunks)-1].IsLast || chunks[len(chunks)-1].Err != nil {
		t.Fatalf("unexpected final chunk: %+v", chunks[len(chunks)-1])
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 || ws.TotalRequests != 1 {
		t.Fatalf("unexpected worker snapshot: %+v", ws)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 {
		t.Fatalf("unexpected metrics snapshot: active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestSimulatedFailure(t *testing.T) {
	reg, worker, metrics := newTestRegistry(true)
	worker.SetSimulatedFailure(true)

	req := &scheduler.Request{
		ID:           "mock-fail",
		ResponseChan: make(chan scheduler.StreamChunk, 2),
		Context:      context.Background(),
		MaxTokens:    2,
	}
	metrics.IncActiveRequests()

	// Call simulateMockInference through ExecuteRequest bypassing healthy filter
	// by verifying direct failure outcome as well as ExecuteRequest ownership.
	err := reg.simulateMockInference(context.Background(), worker, req, time.Now(), false)
	if err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("expected unavailable worker error from simulateMockInference, got %v", err)
	}
	// simulateMockInference must NOT have closed req.ResponseChan.
	if !req.CompleteWithError(err) {
		t.Fatal("expected ResponseChan to still be open after simulateMockInference returned error")
	}
	chunk, ok := <-req.ResponseChan
	if !ok || !chunk.IsLast || chunk.Err == nil {
		t.Fatalf("expected terminal error chunk, got ok=%v chunk=%+v", ok, chunk)
	}
	if _, ok := <-req.ResponseChan; ok {
		t.Fatal("expected ResponseChan closed after CompleteWithError")
	}
	// Also balance manually incremented metric for the direct call above.
	metrics.DecActiveRequests(false)

	// Verify ExecuteRequest path with tripped worker returns selection failure and cleans up.
	req2 := &scheduler.Request{
		ID:           "exec-tripped",
		ResponseChan: make(chan scheduler.StreamChunk, 1),
		Context:      context.Background(),
		MaxTokens:    2,
	}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), req2)
	chunk2, ok := <-req2.ResponseChan
	if !ok || !chunk2.IsLast || chunk2.Err == nil {
		t.Fatalf("expected terminal error chunk for tripped worker, got ok=%v chunk=%+v", ok, chunk2)
	}
	if _, ok := <-req2.ResponseChan; ok {
		t.Fatal("expected req2 ResponseChan closed")
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
		t.Fatalf("unexpected metrics snapshot: active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestRealFallbackNoDoubleClose(t *testing.T) {
	reg, worker, metrics := newTestRegistry(false) // IsMock = false exercises forwardRealInference
	req := &scheduler.Request{
		ID:           "real-fallback",
		ResponseChan: make(chan scheduler.StreamChunk, 4),
		Context:      context.Background(),
		MaxTokens:    2,
	}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), req)

	var chunks []scheduler.StreamChunk
	for ch := range req.ResponseChan {
		chunks = append(chunks, ch)
	}
	if len(chunks) != 2 || !chunks[1].IsLast || chunks[1].Err != nil {
		t.Fatalf("unexpected fallback chunks: %+v", chunks)
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 || ws.TotalRequests != 1 {
		t.Fatalf("unexpected worker snapshot: %+v", ws)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 {
		t.Fatalf("unexpected metrics snapshot: active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestCancelDuringTTFT(t *testing.T) {
	reg, worker, metrics := newTestRegistry(true)
	reqCtx, cancel := context.WithCancel(context.Background())

	req := &scheduler.Request{
		ID:           "cancel-ttft",
		ResponseChan: make(chan scheduler.StreamChunk, 4),
		Context:      reqCtx,
		MaxTokens:    4,
	}
	metrics.IncActiveRequests()

	done := make(chan struct{})
	go func() {
		defer close(done)
		reg.ExecuteRequest(context.Background(), req)
	}()

	// Cancel immediately before TTFT completes.
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ExecuteRequest did not stop promptly on cancellation during TTFT")
	}

	if chunk, ok := <-req.ResponseChan; ok {
		t.Fatalf("expected closed ResponseChan with no chunks after TTFT cancel, got %+v", chunk)
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 {
		t.Fatalf("expected worker ActiveRequests=0, got %d", ws.ActiveRequests)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
		t.Fatalf("expected ActiveRequests=0 SuccessfulRequests=0, got active=%d ok=%d",
			snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestCancelBetweenTokens(t *testing.T) {
	reg, worker, metrics := newTestRegistry(true)
	reqCtx, cancel := context.WithCancel(context.Background())

	req := &scheduler.Request{
		ID:           "cancel-tokens",
		ResponseChan: make(chan scheduler.StreamChunk, 1),
		Context:      reqCtx,
		MaxTokens:    10,
	}
	metrics.IncActiveRequests()

	done := make(chan struct{})
	go func() {
		defer close(done)
		reg.ExecuteRequest(context.Background(), req)
	}()

	first, ok := <-req.ResponseChan
	if !ok || first.TokenIndex != 1 {
		t.Fatalf("expected first chunk token 1, got ok=%v chunk=%+v", ok, first)
	}
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ExecuteRequest did not stop promptly on cancellation between tokens")
	}

	if _, ok := <-req.ResponseChan; ok {
		t.Fatal("expected ResponseChan to be closed after cancellation")
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 {
		t.Fatalf("expected worker ActiveRequests=0, got %d", ws.ActiveRequests)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
		t.Fatalf("expected ActiveRequests=0 SuccessfulRequests=0, got active=%d ok=%d",
			snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestCancelWhileBlockedSending(t *testing.T) {
	reg, worker, metrics := newTestRegistry(true)
	reqCtx, cancel := context.WithCancel(context.Background())

	// Unbuffered channel guarantees the send blocks inside simulateMockInference.
	req := &scheduler.Request{
		ID:           "cancel-blocked-send",
		ResponseChan: make(chan scheduler.StreamChunk),
		Context:      reqCtx,
		MaxTokens:    4,
	}
	metrics.IncActiveRequests()

	done := make(chan struct{})
	go func() {
		defer close(done)
		reg.ExecuteRequest(context.Background(), req)
	}()

	// Wait deterministically until TTFT has been recorded, meaning execution is
	// right before or blocked on the unbuffered channel send.
	deadline := time.Now().Add(time.Second)
	ttftRecorded := false
	for time.Now().Before(deadline) {
		if metrics.Snapshot().AverageTTFTMs > 0 {
			ttftRecorded = true
			break
		}
		runtime.Gosched()
	}
	if !ttftRecorded {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("ExecuteRequest did not stop after cancellation")
		}
		t.Fatal("TTFT was not recorded; test never reached the blocked-send stage")
	}
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ExecuteRequest did not unblock on cancellation while blocked sending")
	}

	if _, ok := <-req.ResponseChan; ok {
		t.Fatal("expected ResponseChan closed after unblocking send")
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 {
		t.Fatalf("expected worker ActiveRequests=0, got %d", ws.ActiveRequests)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0, got %d", snap.ActiveRequests)
	}
}

func TestExecuteBatchCancellationIsolation(t *testing.T) {
	reg, worker, metrics := newTestRegistry(true)
	cancelCtx, cancel := context.WithCancel(context.Background())

	rCancelled := &scheduler.Request{
		ID:           "batch-cancel",
		ResponseChan: make(chan scheduler.StreamChunk, 4),
		Context:      cancelCtx,
		MaxTokens:    10,
	}
	rLive := &scheduler.Request{
		ID:           "batch-live",
		ResponseChan: make(chan scheduler.StreamChunk, 8),
		Context:      context.Background(),
		MaxTokens:    3,
	}
	metrics.IncActiveRequests()
	metrics.IncActiveRequests()
	cancel()

	if err := reg.ExecuteBatch(context.Background(), []*scheduler.Request{rCancelled, rLive}); err != nil {
		t.Fatalf("unexpected ExecuteBatch error: %v", err)
	}

	if ch, ok := <-rCancelled.ResponseChan; ok {
		t.Fatalf("expected cancelled request closed without chunks, got %+v", ch)
	}

	var liveChunks []scheduler.StreamChunk
	for ch := range rLive.ResponseChan {
		liveChunks = append(liveChunks, ch)
	}
	if len(liveChunks) != 3 || !liveChunks[2].IsLast || liveChunks[2].Err != nil {
		t.Fatalf("expected live sibling to finish cleanly with 3 chunks, got %+v", liveChunks)
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 {
		t.Fatalf("expected worker ActiveRequests=0, got %d", ws.ActiveRequests)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 {
		t.Fatalf("expected active=0 ok=1, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestBatchContextCancellation(t *testing.T) {
	reg, worker, metrics := newTestRegistry(true)
	batchCtx, cancelBatch := context.WithCancel(context.Background())

	req := &scheduler.Request{
		ID:           "batch-ctx-cancel",
		ResponseChan: make(chan scheduler.StreamChunk, 4),
		Context:      context.Background(),
		MaxTokens:    10,
	}
	metrics.IncActiveRequests()

	done := make(chan struct{})
	go func() {
		defer close(done)
		reg.ExecuteRequest(batchCtx, req)
	}()

	cancelBatch()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ExecuteRequest did not terminate on batchCtx cancellation")
	}

	if ch, ok := <-req.ResponseChan; ok {
		t.Fatalf("expected closed ResponseChan with no chunks, got %+v", ch)
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 {
		t.Fatalf("expected worker ActiveRequests=0, got %d", ws.ActiveRequests)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
		t.Fatalf("expected active=0 ok=0, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestRepeatedCancellationsDoNotTripBreaker(t *testing.T) {
	reg, worker, metrics := newTestRegistry(true)

	for i := 0; i < 10; i++ {
		reqCtx, cancel := context.WithCancel(context.Background())
		cancel()
		req := &scheduler.Request{
			ID:           "repeated-cancel",
			ResponseChan: make(chan scheduler.StreamChunk, 1),
			Context:      reqCtx,
			MaxTokens:    2,
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)
		if _, ok := <-req.ResponseChan; ok {
			t.Fatalf("cancel %d: expected closed ResponseChan", i)
		}
	}

	for i := 0; i < 10; i++ {
		reqCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		req := &scheduler.Request{
			ID:           "repeated-deadline",
			ResponseChan: make(chan scheduler.StreamChunk, 1),
			Context:      reqCtx,
			MaxTokens:    2,
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)
		cancel()
		if _, ok := <-req.ResponseChan; ok {
			t.Fatalf("deadline %d: expected closed ResponseChan", i)
		}
	}

	state, failCount, _, _ := breakerSnapshot(worker.Breaker)
	if state != StateHealthy || failCount != 0 {
		t.Fatalf("expected breaker untouched after cancellations, got state=%s failCount=%d", state, failCount)
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 || ws.CircuitTripped || ws.AverageLatencyMs != 0 {
		t.Fatalf("unexpected worker snapshot after cancellations: %+v", ws)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
		t.Fatalf("expected active=0 ok=0, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestCancellationsPreserveFailureCount(t *testing.T) {
	reg, worker, metrics := newTestRegistry(true)

	runCancel := func() {
		reqCtx, cancel := context.WithCancel(context.Background())
		cancel()
		req := &scheduler.Request{
			ID:           "interleaved-cancel",
			ResponseChan: make(chan scheduler.StreamChunk, 1),
			Context:      reqCtx,
			MaxTokens:    2,
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)
		<-req.ResponseChan
	}

	// 1 backend failure -> Healthy (failCount=1)
	worker.IncActive()
	worker.DecActiveWithOutcome(0, OutcomeFailure)
	for i := 0; i < 6; i++ {
		runCancel()
	}
	state, failCount, _, _ := breakerSnapshot(worker.Breaker)
	if state != StateHealthy || failCount != 1 {
		t.Fatalf("expected Healthy failCount=1 after cancellations, got state=%s failCount=%d", state, failCount)
	}

	// 2nd backend failure -> Degraded (failCount=2)
	worker.IncActive()
	worker.DecActiveWithOutcome(0, OutcomeFailure)
	if got := worker.Breaker.State(); got != StateDegraded {
		t.Fatalf("expected StateDegraded on 2nd real failure, got %s", got)
	}

	// 2 more failures (failCount=4), interleave cancellations, then 5th failure trips breaker.
	worker.IncActive()
	worker.DecActiveWithOutcome(0, OutcomeFailure)
	worker.IncActive()
	worker.DecActiveWithOutcome(0, OutcomeFailure)
	for i := 0; i < 6; i++ {
		runCancel()
	}
	state, failCount, _, _ = breakerSnapshot(worker.Breaker)
	if state != StateDegraded || failCount != 4 {
		t.Fatalf("expected Degraded failCount=4 after cancellations, got state=%s failCount=%d", state, failCount)
	}

	worker.IncActive()
	worker.DecActiveWithOutcome(0, OutcomeFailure)
	if got := worker.Breaker.State(); got != StateDead {
		t.Fatalf("expected StateDead on 5th real failure, got %s", got)
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 || !ws.CircuitTripped {
		t.Fatalf("expected active=0 tripped=true, got %+v", ws)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 {
		t.Fatalf("expected global ActiveRequests=0, got %d", snap.ActiveRequests)
	}
}

func TestExecuteRequestBackendFailureUpdatesBreaker(t *testing.T) {
	reg, worker, metrics := newTestRegistry(true)

	// Mark simulatedFailure directly so the worker stays selectable (breaker still
	// Healthy) and ExecuteRequest actually enters simulateMockInference and its
	// deferred OutcomeFailure branch.
	worker.mu.Lock()
	worker.simulatedFailure = true
	worker.mu.Unlock()

	req := &scheduler.Request{
		ID:           "backend-failure",
		ResponseChan: make(chan scheduler.StreamChunk, 1),
		Context:      context.Background(),
		MaxTokens:    2,
	}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), req)

	chunk, ok := <-req.ResponseChan
	if !ok || !chunk.IsLast || chunk.Err == nil || !strings.Contains(chunk.Err.Error(), "unavailable") {
		t.Fatalf("expected terminal unavailable error chunk, got ok=%v chunk=%+v", ok, chunk)
	}
	if _, ok := <-req.ResponseChan; ok {
		t.Fatal("expected ResponseChan to be closed")
	}

	state, failCount, _, _ := breakerSnapshot(worker.Breaker)
	if state != StateHealthy || failCount != 1 {
		t.Fatalf("expected Healthy with failCount=1, got state=%s failCount=%d", state, failCount)
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 || ws.TotalRequests != 1 || ws.AverageLatencyMs != 0 {
		t.Fatalf("expected worker active=0 total=1 latency=0, got %+v", ws)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
		t.Fatalf("expected global active=0 ok=0, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

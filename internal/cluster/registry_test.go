package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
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

func TestExecuteRequestRealHTTPSuccess(t *testing.T) {
	var mu sync.Mutex
	var gotMethod, gotPath, gotContentType string
	var gotPayload upstreamChatCompletionRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p upstreamChatCompletionRequest
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotContentType = r.Header.Get("Content-Type")
		gotPayload = p
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    "chatcmpl-upstream-1",
			"model": p.Model,
			"choices": []map[string]any{
				{
					"index":   0,
					"message": map[string]string{"role": "assistant", "content": "real reply"},
				},
			},
			"usage": map[string]int{
				"prompt_tokens":     5,
				"completion_tokens": 2,
				"total_tokens":      7,
			},
		})
	}))
	defer srv.Close()

	metrics := telemetry.NewMetricsCollector()
	reg := NewClusterRegistry(router.NewHashRing(16), metrics)
	worker := NewWorkerNode("Worker-1", srv.URL+"/", 64, false)
	reg.RegisterWorker(worker)

	req := &scheduler.Request{
		ID:           "real-ok",
		Model:        "llama-3-8b",
		Messages:     []scheduler.ChatMessage{{Role: "user", Content: "ping"}},
		ResponseChan: make(chan scheduler.StreamChunk, 4),
		Context:      context.Background(),
		MaxTokens:    64,
		Temperature:  0.7,
	}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), req)

	var chunks []scheduler.StreamChunk
	for ch := range req.ResponseChan {
		chunks = append(chunks, ch)
	}
	if len(chunks) != 1 || !chunks[0].IsLast || chunks[0].Err != nil || chunks[0].Content != "real reply" {
		t.Fatalf("unexpected real upstream chunks: %+v", chunks)
	}
	if chunks[0].TotalTokens != 2 {
		t.Fatalf("expected TotalTokens=2 (completion tokens), got %d", chunks[0].TotalTokens)
	}
	mu.Lock()
	method, path, contentType, payload := gotMethod, gotPath, gotContentType, gotPayload
	mu.Unlock()
	if method != http.MethodPost || path != "/v1/chat/completions" || contentType != "application/json" {
		t.Fatalf("unexpected upstream request: method=%s path=%s contentType=%s", method, path, contentType)
	}
	if payload.Model != "llama-3-8b" || payload.Stream || payload.MaxTokens != 64 || payload.Temperature != 0.7 {
		t.Fatalf("unexpected serialized payload: %+v", payload)
	}
	if len(payload.Messages) != 1 || payload.Messages[0].Content != "ping" {
		t.Fatalf("unexpected messages: %+v", payload.Messages)
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 || ws.TotalRequests != 1 {
		t.Fatalf("unexpected worker snapshot: %+v", ws)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 || snap.TotalTokens != 2 {
		t.Fatalf("unexpected metrics snapshot: active=%d ok=%d tokens=%d", snap.ActiveRequests, snap.SuccessfulRequests, snap.TotalTokens)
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

func healthSnapshot(c *ClusterRegistry) healthState {
	c.healthMu.Lock()
	defer c.healthMu.Unlock()
	return c.healthState
}

func waitForGoroutinesAtMost(t *testing.T, max int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= max {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("goroutine count stayed above %d: got %d", max, runtime.NumGoroutine())
}

func TestClusterHealthChecksStopBeforeStartIsTerminal(t *testing.T) {
	var pinged atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pinged.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	reg.healthInterval = 10 * time.Millisecond
	reg.RegisterWorker(NewWorkerNode("Worker-1", srv.URL, 16, false))

	baseline := runtime.NumGoroutine()
	reg.Stop()
	// Repeated Stop before Start must be a no-op and healthDone must be closed.
	reg.Stop()

	if got := healthSnapshot(reg); got != healthStopped {
		t.Fatalf("expected healthStopped after Stop, got %d", got)
	}
	select {
	case _, ok := <-reg.healthDone:
		if ok {
			t.Fatal("expected healthDone to be closed")
		}
	default:
		t.Fatal("expected healthDone to be closed immediately")
	}

	// Start after Stop must be a terminal no-op.
	reg.StartHealthChecks(context.Background())
	if got := healthSnapshot(reg); got != healthStopped {
		t.Fatalf("expected healthStopped after Start-after-Stop, got %d", got)
	}
	if pinged.Load() {
		t.Fatal("expected no health-check ping after terminal Stop")
	}
	waitForGoroutinesAtMost(t, baseline)
}

func TestClusterHealthChecksRepeatedStartStartsOneGoroutine(t *testing.T) {
	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	reg.healthInterval = time.Hour

	runtime.Gosched()
	baseline := runtime.NumGoroutine()

	for i := 0; i < 5; i++ {
		reg.StartHealthChecks(context.Background())
	}

	if got := healthSnapshot(reg); got != healthRunning {
		t.Fatalf("expected healthRunning, got %d", got)
	}
	if got := runtime.NumGoroutine(); got > baseline+1 {
		t.Fatalf("expected at most 1 health-check goroutine, baseline=%d got=%d", baseline, got)
	}

	reg.Stop()
	if got := healthSnapshot(reg); got != healthStopped {
		t.Fatalf("expected healthStopped, got %d", got)
	}
	waitForGoroutinesAtMost(t, baseline)
}

type blockingRoundTripper struct {
	started    chan struct{}
	cancelled  chan struct{}
	release    chan struct{}
	startOnce  sync.Once
	cancelOnce sync.Once
}

func (rt *blockingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.startOnce.Do(func() { close(rt.started) })
	// Wait for Stop() to cancel the ping context, then stay blocked until release
	// so the test proves every concurrent Stop caller waits for the in-flight ping.
	<-req.Context().Done()
	rt.cancelOnce.Do(func() { close(rt.cancelled) })
	<-rt.release
	return nil, req.Context().Err()
}

func TestClusterHealthChecksRepeatedAndConcurrentStop(t *testing.T) {
	rt := &blockingRoundTripper{
		started:   make(chan struct{}),
		cancelled: make(chan struct{}),
		release:   make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(rt.release) }) }
	defer release()

	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	reg.healthInterval = 10 * time.Millisecond
	reg.httpClient = &http.Client{Transport: rt, Timeout: 5 * time.Second}
	reg.RegisterWorker(NewWorkerNode("Worker-1", "http://example.invalid", 16, false))

	reg.StartHealthChecks(context.Background())
	select {
	case <-rt.started:
	case <-time.After(time.Second):
		release()
		reg.Stop()
		t.Fatal("health-check ping never started")
	}

	const callers = 6
	var stopReturned atomic.Int64
	allDone := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			reg.Stop()
			stopReturned.Add(1)
		}()
	}
	go func() {
		wg.Wait()
		close(allDone)
	}()

	// Wait deterministically until a Stop caller has entered healthStopping and
	// the ping context has been cancelled while RoundTrip is still blocked.
	deadline := time.Now().Add(time.Second)
	enteredStopping := false
	for time.Now().Before(deadline) {
		if healthSnapshot(reg) == healthStopping {
			enteredStopping = true
			break
		}
		runtime.Gosched()
	}
	if !enteredStopping {
		release()
		<-allDone
		t.Fatal("no Stop caller entered healthStopping")
	}

	select {
	case <-rt.cancelled:
	case <-time.After(time.Second):
		release()
		<-allDone
		t.Fatal("Stop did not cancel the in-flight ping context")
	}

	if got := stopReturned.Load(); got != 0 {
		release()
		<-allDone
		t.Fatalf("expected 0 Stop callers to return while ping is blocked, got %d", got)
	}
	select {
	case <-reg.healthDone:
		release()
		<-allDone
		t.Fatal("expected healthDone to remain open while ping is blocked")
	default:
	}

	// Unblock RoundTrip and confirm every concurrent Stop caller finishes cleanly.
	release()

	select {
	case <-allDone:
	case <-time.After(time.Second):
		t.Fatal("concurrent Stop callers did not complete promptly after ping release")
	}

	if got := stopReturned.Load(); got != callers {
		t.Fatalf("expected %d Stop callers to return, got %d", callers, got)
	}
	if got := healthSnapshot(reg); got != healthStopped {
		t.Fatalf("expected healthStopped, got %d", got)
	}

	// Repeated Stop and Start after completion must be no-ops.
	reg.Stop()
	reg.StartHealthChecks(context.Background())
	if got := healthSnapshot(reg); got != healthStopped {
		t.Fatalf("expected healthStopped to remain terminal, got %d", got)
	}
}

func TestClusterHealthChecksConcurrentStartStopRace(t *testing.T) {
	for i := 0; i < 100; i++ {
		reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
		reg.healthInterval = time.Hour

		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				reg.StartHealthChecks(context.Background())
			}()
			go func() {
				defer wg.Done()
				reg.Stop()
			}()
		}
		wg.Wait()

		if got := healthSnapshot(reg); got != healthStopped {
			t.Fatalf("round %d: expected terminal healthStopped state, got %d", i, got)
		}
		select {
		case _, ok := <-reg.healthDone:
			if ok {
				t.Fatalf("round %d: expected healthDone closed", i)
			}
		default:
			t.Fatalf("round %d: expected healthDone closed immediately", i)
		}

		// Subsequent Start must remain a terminal no-op.
		reg.StartHealthChecks(context.Background())
		if got := healthSnapshot(reg); got != healthStopped {
			t.Fatalf("round %d: Start after Stop changed state to %d", i, got)
		}
	}
}

func TestClusterHealthChecksStopCancelsInFlightPing(t *testing.T) {
	pingStarted := make(chan struct{})
	pingCancelled := make(chan struct{})
	var worker2Pinged atomic.Bool
	var startOnce sync.Once
	var cancelOnce sync.Once

	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		startOnce.Do(func() { close(pingStarted) })
		<-r.Context().Done()
		cancelOnce.Do(func() { close(pingCancelled) })
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		worker2Pinged.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv2.Close()

	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	reg.healthInterval = 10 * time.Millisecond
	// Concurrency=1 verifies cancellation prevents starting subsequent worker pings.
	reg.healthMaxConcurrency = 1
	reg.httpClient = &http.Client{Timeout: 5 * time.Second}
	reg.RegisterWorker(NewWorkerNode("Worker-1", srv1.URL, 16, false))
	reg.RegisterWorker(NewWorkerNode("Worker-2", srv2.URL, 16, false))

	baseline := runtime.NumGoroutine()
	reg.StartHealthChecks(context.Background())

	select {
	case <-pingStarted:
	case <-time.After(time.Second):
		reg.Stop()
		t.Fatal("first health-check ping never started")
	}

	stopDone := make(chan struct{})
	start := time.Now()
	go func() {
		defer close(stopDone)
		reg.Stop()
	}()

	select {
	case <-stopDone:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Stop did not cancel in-flight health-check ping promptly")
	}

	if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
		t.Fatalf("Stop waited too long cancelling in-flight ping: %v", elapsed)
	}
	select {
	case <-pingCancelled:
	case <-time.After(time.Second):
		t.Fatal("server did not observe ping request cancellation")
	}
	if worker2Pinged.Load() {
		t.Fatal("expected pingAllWorkers not to ping subsequent workers after cancellation")
	}
	if got := healthSnapshot(reg); got != healthStopped {
		t.Fatalf("expected healthStopped, got %d", got)
	}
	waitForGoroutinesAtMost(t, baseline+1)
}

func TestClusterHealthChecksParentContextCancel(t *testing.T) {
	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	reg.healthInterval = time.Hour

	runtime.Gosched()
	baseline := runtime.NumGoroutine()

	parentCtx, cancel := context.WithCancel(context.Background())
	reg.StartHealthChecks(parentCtx)
	cancel()

	// Goroutine must exit on parent cancellation without hanging.
	waitForGoroutinesAtMost(t, baseline)

	// Start after parent cancellation must remain a no-op (state is not idle).
	reg.StartHealthChecks(context.Background())
	waitForGoroutinesAtMost(t, baseline)

	// Stop transitions cleanly to healthStopped and closes healthDone once.
	reg.Stop()
	if got := healthSnapshot(reg); got != healthStopped {
		t.Fatalf("expected healthStopped after Stop, got %d", got)
	}
	select {
	case _, ok := <-reg.healthDone:
		if ok {
			t.Fatal("expected healthDone closed")
		}
	default:
		t.Fatal("expected healthDone closed immediately")
	}
	// Calling Stop again must remain safe.
	reg.Stop()
}

type trackingReadCloser struct {
	io.Reader
	closes atomic.Int64
}

func (trc *trackingReadCloser) Close() error {
	trc.closes.Add(1)
	return nil
}

func TestExecuteRequestRealRawPromptPreserved(t *testing.T) {
	longPrompt := strings.Repeat("a", 400)
	var mu sync.Mutex
	var gotPayload upstreamChatCompletionRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p upstreamChatCompletionRequest
		_ = json.NewDecoder(r.Body).Decode(&p)
		mu.Lock()
		gotPayload = p
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]string{"role": "assistant", "content": "ok"}}},
		})
	}))
	defer srv.Close()

	metrics := telemetry.NewMetricsCollector()
	reg := NewClusterRegistry(router.NewHashRing(16), metrics)
	reg.RegisterWorker(NewWorkerNode("Worker-1", srv.URL, 16, false))

	req := &scheduler.Request{
		ID:           "raw-prompt",
		Prompt:       longPrompt[:256], // truncated prefix
		RawPrompt:    longPrompt,
		ResponseChan: make(chan scheduler.StreamChunk, 1),
		Context:      context.Background(),
	}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), req)
	for range req.ResponseChan {
	}

	mu.Lock()
	payload := gotPayload
	mu.Unlock()
	if len(payload.Messages) != 1 || payload.Messages[0].Content != longPrompt {
		t.Fatalf("expected full raw prompt len=%d, got messages=%+v", len(longPrompt), payload.Messages)
	}
}

func TestExecuteRequestRealUpstreamStatusAndBreakerPolicy(t *testing.T) {
	cases := []struct {
		status      int
		body        string
		wantMsg     string
		wantFailure bool
	}{
		{http.StatusBadRequest, `{"error":{"message":"bad param"}}`, "bad param", false},
		{http.StatusUnauthorized, `{"error":{"message":"bad key"}}`, "bad key", false},
		{http.StatusForbidden, `{"error":{"message":"forbidden"}}`, "forbidden", false},
		{http.StatusNotFound, `{"error":{"message":"model missing"}}`, "model missing", false},
		{http.StatusUnprocessableEntity, `{"error":{"message":"invalid body"}}`, "invalid body", false},
		{http.StatusRequestTimeout, `timeout`, "timeout", true},
		{http.StatusTooManyRequests, `{"error":{"message":"overloaded"}}`, "overloaded", true},
		{http.StatusInternalServerError, `{"error":{"message":"server boom"}}`, "server boom", true},
		{http.StatusServiceUnavailable, `plain unavailable`, "plain unavailable", true},
	}

	for _, tc := range cases {
		t.Run(fmt.Sprintf("status_%d", tc.status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()

			metrics := telemetry.NewMetricsCollector()
			reg := NewClusterRegistry(router.NewHashRing(16), metrics)
			worker := NewWorkerNode("Worker-1", srv.URL, 16, false)
			reg.RegisterWorker(worker)

			req := &scheduler.Request{
				ID:           fmt.Sprintf("status-%d", tc.status),
				Prompt:       "hi",
				ResponseChan: make(chan scheduler.StreamChunk, 1),
				Context:      context.Background(),
			}
			metrics.IncActiveRequests()
			reg.ExecuteRequest(context.Background(), req)

			chunk, ok := <-req.ResponseChan
			if !ok || !chunk.IsLast || chunk.Err == nil {
				t.Fatalf("expected terminal error chunk, got ok=%v chunk=%+v", ok, chunk)
			}
			if _, ok := <-req.ResponseChan; ok {
				t.Fatal("expected ResponseChan closed")
			}

			var upErr *UpstreamError
			if !errors.As(chunk.Err, &upErr) {
				t.Fatalf("expected *UpstreamError, got %T: %v", chunk.Err, chunk.Err)
			}
			if upErr.StatusCode != tc.status || !strings.Contains(upErr.Message, tc.wantMsg) {
				t.Fatalf("expected status=%d msg=%q, got %+v", tc.status, tc.wantMsg, upErr)
			}

			_, failCount, _, _ := breakerSnapshot(worker.Breaker)
			var wantFails int64
			if tc.wantFailure {
				wantFails = 1
			}
			if failCount != wantFails {
				t.Fatalf("status %d: expected breaker failCount=%d, got %d", tc.status, wantFails, failCount)
			}
			if ws := worker.Snapshot(); ws.ActiveRequests != 0 {
				t.Fatalf("expected worker ActiveRequests=0, got %d", ws.ActiveRequests)
			}
			if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
				t.Fatalf("expected global active=0 ok=0, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
			}
		})
	}
}

func TestExecuteRequestRealConnectionRefusedAndTransportError(t *testing.T) {
	t.Run("connection refused", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		url := srv.URL
		srv.Close() // Guarantees connection refused.

		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		worker := NewWorkerNode("Worker-1", url, 16, false)
		reg.RegisterWorker(worker)

		req := &scheduler.Request{
			ID:           "conn-refused",
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 1),
			Context:      context.Background(),
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)

		chunk, ok := <-req.ResponseChan
		if !ok || chunk.Err == nil {
			t.Fatalf("expected connection refused error, got ok=%v chunk=%+v", ok, chunk)
		}
		if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 1 {
			t.Fatalf("expected failCount=1, got %d", failCount)
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})

	t.Run("dns or transport failure", func(t *testing.T) {
		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.inferenceClient = &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return nil, errors.New("lookup failed: no such host")
			}),
		}
		worker := NewWorkerNode("Worker-1", "http://nonexistent.invalid", 16, false)
		reg.RegisterWorker(worker)

		req := &scheduler.Request{
			ID:           "dns-fail",
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 1),
			Context:      context.Background(),
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)

		chunk, ok := <-req.ResponseChan
		if !ok || chunk.Err == nil || !strings.Contains(chunk.Err.Error(), "no such host") {
			t.Fatalf("expected transport error, got ok=%v chunk=%+v", ok, chunk)
		}
		if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 1 {
			t.Fatalf("expected failCount=1, got %d", failCount)
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})
}

func TestExecuteRequestRealCancellationAndTimeouts(t *testing.T) {
	t.Run("caller cancellation", func(t *testing.T) {
		started := make(chan struct{})
		upstreamCancelled := make(chan struct{})

		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.inferenceClient = &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				close(started)
				<-req.Context().Done()
				close(upstreamCancelled)
				return nil, req.Context().Err()
			}),
		}
		worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
		reg.RegisterWorker(worker)

		reqCtx, cancel := context.WithCancel(context.Background())
		req := &scheduler.Request{
			ID:           "real-cancel",
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 1),
			Context:      reqCtx,
		}
		metrics.IncActiveRequests()

		done := make(chan struct{})
		go func() {
			defer close(done)
			reg.ExecuteRequest(context.Background(), req)
		}()

		select {
		case <-started:
		case <-time.After(time.Second):
			cancel()
			t.Fatal("upstream request never started")
		}
		cancel()

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("ExecuteRequest did not return after cancellation")
		}
		select {
		case <-upstreamCancelled:
		case <-time.After(time.Second):
			t.Fatal("upstream request context was not cancelled")
		}
		if ch, ok := <-req.ResponseChan; ok {
			t.Fatalf("expected closed empty ResponseChan on cancel, got %+v", ch)
		}
		if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 0 {
			t.Fatalf("expected breaker unchanged on caller cancel, got failCount=%d", failCount)
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})

	t.Run("caller deadline does not trip breaker", func(t *testing.T) {
		started := make(chan struct{})
		upstreamCancelled := make(chan struct{})

		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.SetInferenceTimeout(5 * time.Second)
		reg.inferenceClient = &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				close(started)
				<-req.Context().Done()
				close(upstreamCancelled)
				return nil, req.Context().Err()
			}),
		}
		worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
		reg.RegisterWorker(worker)

		reqCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(60*time.Millisecond))
		defer cancel()
		req := &scheduler.Request{
			ID:           "caller-deadline",
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 1),
			Context:      reqCtx,
		}
		metrics.IncActiveRequests()

		done := make(chan struct{})
		go func() {
			defer close(done)
			reg.ExecuteRequest(context.Background(), req)
		}()

		select {
		case <-started:
		case <-time.After(time.Second):
			cancel()
			t.Fatal("upstream request never started")
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("ExecuteRequest did not return on caller deadline")
		}
		select {
		case <-upstreamCancelled:
		case <-time.After(time.Second):
			t.Fatal("upstream request context was not cancelled on caller deadline")
		}
		if ch, ok := <-req.ResponseChan; ok {
			t.Fatalf("expected closed empty ResponseChan on caller deadline, got %+v", ch)
		}
		if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 0 {
			t.Fatalf("expected breaker unchanged on caller deadline, got failCount=%d", failCount)
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})

	t.Run("registry inference timeout counts as backend failure", func(t *testing.T) {
		started := make(chan struct{})

		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.SetInferenceTimeout(60 * time.Millisecond)
		reg.inferenceClient = &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				close(started)
				<-req.Context().Done()
				return nil, req.Context().Err()
			}),
		}
		worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
		reg.RegisterWorker(worker)

		req := &scheduler.Request{
			ID:           "real-timeout",
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 1),
			Context:      context.Background(),
		}
		metrics.IncActiveRequests()

		done := make(chan struct{})
		go func() {
			defer close(done)
			reg.ExecuteRequest(context.Background(), req)
		}()

		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("upstream request never started")
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("ExecuteRequest did not time out promptly")
		}

		chunk, ok := <-req.ResponseChan
		if !ok || !errors.Is(chunk.Err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded error chunk, got ok=%v chunk=%+v", ok, chunk)
		}
		if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 1 {
			t.Fatalf("expected breaker failCount=1 on registry inference timeout, got %d", failCount)
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})
}

func TestExecuteRequestRealMalformedOversizedAndBodyClose(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		body      io.Reader
		wantErr   error
		wantFails int64
	}{
		{
			name:      "200 valid closes body",
			status:    http.StatusOK,
			body:      strings.NewReader(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`),
			wantErr:   nil,
			wantFails: 0,
		},
		{
			name:      "400 closes body",
			status:    http.StatusBadRequest,
			body:      strings.NewReader(`{"error":{"message":"bad"}}`),
			wantErr:   &UpstreamError{StatusCode: http.StatusBadRequest},
			wantFails: 0,
		},
		{
			name:      "oversized 400 preserves status and does not trip breaker",
			status:    http.StatusBadRequest,
			body:      strings.NewReader(strings.Repeat("e", maxUpstreamResponseBytes+10)),
			wantErr:   &UpstreamError{StatusCode: http.StatusBadRequest},
			wantFails: 0,
		},
		{
			name:      "500 closes body",
			status:    http.StatusInternalServerError,
			body:      strings.NewReader(`{"error":{"message":"err"}}`),
			wantErr:   &UpstreamError{StatusCode: http.StatusInternalServerError},
			wantFails: 1,
		},
		{
			name:      "malformed JSON closes body",
			status:    http.StatusOK,
			body:      strings.NewReader(`{not-json`),
			wantErr:   ErrMalformedUpstreamResponse,
			wantFails: 1,
		},
		{
			name:      "empty choices closes body",
			status:    http.StatusOK,
			body:      strings.NewReader(`{"choices":[]}`),
			wantErr:   ErrMalformedUpstreamResponse,
			wantFails: 1,
		},
		{
			name:      "oversized body closes body",
			status:    http.StatusOK,
			body:      strings.NewReader(strings.Repeat("x", maxUpstreamResponseBytes+10)),
			wantErr:   ErrUpstreamResponseTooLarge,
			wantFails: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tracker := &trackingReadCloser{Reader: tc.body}
			metrics := telemetry.NewMetricsCollector()
			reg := NewClusterRegistry(router.NewHashRing(16), metrics)
			reg.inferenceClient = &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: tc.status,
						Header:     make(http.Header),
						Body:       tracker,
						Request:    req,
					}, nil
				}),
			}
			worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
			reg.RegisterWorker(worker)

			req := &scheduler.Request{
				ID:           "body-close",
				Prompt:       "hi",
				ResponseChan: make(chan scheduler.StreamChunk, 1),
				Context:      context.Background(),
			}
			metrics.IncActiveRequests()
			reg.ExecuteRequest(context.Background(), req)

			chunk, ok := <-req.ResponseChan
			if tc.wantErr == nil {
				if !ok || chunk.Err != nil || !chunk.IsLast {
					t.Fatalf("expected valid chunk, got ok=%v chunk=%+v", ok, chunk)
				}
			} else {
				if !ok || chunk.Err == nil {
					t.Fatalf("expected error chunk, got ok=%v chunk=%+v", ok, chunk)
				}
				var upErr *UpstreamError
				if wantUp, isUp := tc.wantErr.(*UpstreamError); isUp {
					if !errors.As(chunk.Err, &upErr) {
						t.Fatalf("expected *UpstreamError, got %v", chunk.Err)
					}
					if wantUp.StatusCode != 0 && upErr.StatusCode != wantUp.StatusCode {
						t.Fatalf("expected upstream status %d, got %d (%v)", wantUp.StatusCode, upErr.StatusCode, upErr)
					}
				} else if !errors.Is(chunk.Err, tc.wantErr) {
					t.Fatalf("expected error %v, got %v", tc.wantErr, chunk.Err)
				}
			}
			if got := tracker.closes.Load(); got != 1 {
				t.Fatalf("expected resp.Body.Close called exactly once, got %d", got)
			}
			if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != tc.wantFails {
				t.Fatalf("expected failCount=%d, got %d", tc.wantFails, failCount)
			}
			if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
				t.Fatal("expected active counters balanced to 0")
			}
		})
	}
}

type trickleReader struct {
	data      []byte
	pos       int
	chunkSize int
}

func (tr *trickleReader) Read(p []byte) (int, error) {
	if tr.pos >= len(tr.data) {
		return 0, io.EOF
	}
	n := tr.chunkSize
	if len(p) < n {
		n = len(p)
	}
	if rem := len(tr.data) - tr.pos; rem < n {
		n = rem
	}
	copy(p, tr.data[tr.pos:tr.pos+n])
	tr.pos += n
	return n, nil
}

func TestExecuteRequestRealStreamingSuccess(t *testing.T) {
	var mu sync.Mutex
	var gotAccept string
	var gotPayload upstreamChatCompletionRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p upstreamChatCompletionRequest
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		gotAccept = r.Header.Get("Accept")
		gotPayload = p
		mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		flusher := w.(http.Flusher)

		events := []string{
			": keep-alive\r\n\r\n",
			"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\r\n\r\n",
			"data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}\r\n\r\n",
			"data: {\"choices\":[{\"delta\":{\"content\":\" world\"}}]}\n\n",
			"data: {\"choices\":[]}\n\n",
			"data: [DONE]\r\n\r\n",
		}
		for _, ev := range events {
			_, _ = io.WriteString(w, ev)
			flusher.Flush()
		}
	}))
	defer srv.Close()

	metrics := telemetry.NewMetricsCollector()
	reg := NewClusterRegistry(router.NewHashRing(16), metrics)
	worker := NewWorkerNode("Worker-1", srv.URL, 16, false)
	reg.RegisterWorker(worker)

	req := &scheduler.Request{
		ID:           "stream-ok",
		Model:        "llama-3-8b",
		Messages:     []scheduler.ChatMessage{{Role: "user", Content: "hi"}},
		Stream:       true,
		ResponseChan: make(chan scheduler.StreamChunk, 8),
		Context:      context.Background(),
	}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), req)

	var chunks []scheduler.StreamChunk
	for ch := range req.ResponseChan {
		chunks = append(chunks, ch)
	}

	mu.Lock()
	accept, payload := gotAccept, gotPayload
	mu.Unlock()
	if accept != "text/event-stream" || !payload.Stream || payload.Model != "llama-3-8b" {
		t.Fatalf("unexpected upstream streaming request: accept=%q payload=%+v", accept, payload)
	}
	if len(chunks) != 3 {
		t.Fatalf("expected 2 content chunks + 1 terminal IsLast chunk, got %d: %+v", len(chunks), chunks)
	}
	if chunks[0].Content != "Hello" || chunks[0].IsLast || chunks[0].TokenIndex != 1 {
		t.Fatalf("unexpected chunk 0: %+v", chunks[0])
	}
	if chunks[1].Content != " world" || chunks[1].IsLast || chunks[1].TokenIndex != 2 {
		t.Fatalf("unexpected chunk 1: %+v", chunks[1])
	}
	if chunks[2].Content != "" || !chunks[2].IsLast || chunks[2].Err != nil || chunks[2].TotalTokens != 2 {
		t.Fatalf("unexpected terminal chunk: %+v", chunks[2])
	}
	if ws := worker.Snapshot(); ws.ActiveRequests != 0 || ws.TotalRequests != 1 {
		t.Fatalf("unexpected worker snapshot: %+v", ws)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 || snap.TotalTokens != 2 {
		t.Fatalf("unexpected metrics snapshot: active=%d ok=%d tokens=%d", snap.ActiveRequests, snap.SuccessfulRequests, snap.TotalTokens)
	}
}

func TestExecuteRequestRealStreamingMultilineAndSplitReads(t *testing.T) {
	streamBody := "data: {\"choices\":[{\"delta\":\n" +
		"data: {\"content\":\"split\"}}]}\n\n" +
		"data: [DONE]\n\n"

	tracker := &trackingReadCloser{Reader: &trickleReader{data: []byte(streamBody), chunkSize: 3}}
	metrics := telemetry.NewMetricsCollector()
	reg := NewClusterRegistry(router.NewHashRing(16), metrics)
	reg.inferenceClient = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hdr := make(http.Header)
			hdr.Set("Content-Type", "TEXT/EVENT-STREAM; charset=UTF-8")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     hdr,
				Body:       tracker,
				Request:    req,
			}, nil
		}),
	}
	worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
	reg.RegisterWorker(worker)

	req := &scheduler.Request{
		ID:           "stream-split",
		Prompt:       "hi",
		Stream:       true,
		ResponseChan: make(chan scheduler.StreamChunk, 4),
		Context:      context.Background(),
	}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), req)

	var chunks []scheduler.StreamChunk
	for ch := range req.ResponseChan {
		chunks = append(chunks, ch)
	}
	if len(chunks) != 2 || chunks[0].Content != "split" || !chunks[1].IsLast || chunks[1].Err != nil {
		t.Fatalf("unexpected split-read chunks: %+v", chunks)
	}
	if got := tracker.closes.Load(); got != 1 {
		t.Fatalf("expected resp.Body.Close called once, got %d", got)
	}
	if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
		t.Fatal("expected active counters balanced to 0")
	}
}

func TestExecuteRequestRealStreamingDoneWithBlankLineSucceeds(t *testing.T) {
	tracker := &trackingReadCloser{Reader: strings.NewReader("data: [DONE]\n\n")}
	metrics := telemetry.NewMetricsCollector()
	reg := NewClusterRegistry(router.NewHashRing(16), metrics)
	reg.inferenceClient = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hdr := make(http.Header)
			hdr.Set("Content-Type", "text/event-stream")
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     hdr,
				Body:       tracker,
				Request:    req,
			}, nil
		}),
	}
	worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
	reg.RegisterWorker(worker)

	req := &scheduler.Request{
		ID:           "done-only",
		Prompt:       "hi",
		Stream:       true,
		ResponseChan: make(chan scheduler.StreamChunk, 4),
		Context:      context.Background(),
	}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), req)

	var chunks []scheduler.StreamChunk
	for ch := range req.ResponseChan {
		chunks = append(chunks, ch)
	}
	if len(chunks) != 1 || chunks[0].Content != "" || !chunks[0].IsLast || chunks[0].Err != nil || chunks[0].TotalTokens != 0 {
		t.Fatalf("expected single terminal IsLast chunk with empty content, got %+v", chunks)
	}
	if got := tracker.closes.Load(); got != 1 {
		t.Fatalf("expected resp.Body.Close called once, got %d", got)
	}
	if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 0 {
		t.Fatalf("expected failCount=0, got %d", failCount)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 {
		t.Fatalf("expected active=0 ok=1, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestRealStreamingLimitsAndContentType(t *testing.T) {
	halfOver := strings.Repeat("x", (maxSSEEventBytes/2)+10)
	cases := []struct {
		name        string
		contentType string
		body        string
		wantErr     error
	}{
		{
			name:        "unexpected content type application/json",
			contentType: "application/json",
			body:        `{"choices":[{"message":{"content":"nope"}}]}`,
			wantErr:     ErrUnexpectedContentType,
		},
		{
			name:        "missing content type",
			contentType: "",
			body:        "data: [DONE]\n\n",
			wantErr:     ErrUnexpectedContentType,
		},
		{
			name:        "single line exceeds 1 MiB",
			contentType: "text/event-stream",
			body:        "data: " + strings.Repeat("a", maxSSEEventBytes+5) + "\n\n",
			wantErr:     ErrUpstreamResponseTooLarge,
		},
		{
			name:        "multi-line event exceeds 1 MiB",
			contentType: "text/event-stream",
			body:        "data: " + halfOver + "\ndata: " + halfOver + "\n\n",
			wantErr:     ErrUpstreamResponseTooLarge,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tracker := &trackingReadCloser{Reader: strings.NewReader(tc.body)}
			metrics := telemetry.NewMetricsCollector()
			reg := NewClusterRegistry(router.NewHashRing(16), metrics)
			reg.inferenceClient = &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					hdr := make(http.Header)
					if tc.contentType != "" {
						hdr.Set("Content-Type", tc.contentType)
					}
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     hdr,
						Body:       tracker,
						Request:    req,
					}, nil
				}),
			}
			worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
			reg.RegisterWorker(worker)

			req := &scheduler.Request{
				ID:           "stream-limit",
				Prompt:       "hi",
				Stream:       true,
				ResponseChan: make(chan scheduler.StreamChunk, 4),
				Context:      context.Background(),
			}
			metrics.IncActiveRequests()
			reg.ExecuteRequest(context.Background(), req)

			chunk, ok := <-req.ResponseChan
			if !ok || !errors.Is(chunk.Err, tc.wantErr) {
				t.Fatalf("expected error %v, got ok=%v chunk=%+v", tc.wantErr, ok, chunk)
			}
			if got := tracker.closes.Load(); got != 1 {
				t.Fatalf("expected resp.Body.Close called once, got %d", got)
			}
			if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 1 {
				t.Fatalf("expected failCount=1, got %d", failCount)
			}
			if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
				t.Fatal("expected active counters balanced to 0")
			}
		})
	}
}

func TestExecuteRequestRealStreamingErrorsAndIncompleteEOF(t *testing.T) {
	cases := []struct {
		name           string
		status         int
		contentType    string
		body           string
		wantContent    string
		wantErrContain string
		wantErrIs      error
		wantFails      int64
	}{
		{
			name:           "http 400 preserves client error policy",
			status:         http.StatusBadRequest,
			contentType:    "application/json",
			body:           `{"error":{"message":"bad stream req"}}`,
			wantErrContain: "bad stream req",
			wantFails:      0,
		},
		{
			name:           "http 429 records breaker failure",
			status:         http.StatusTooManyRequests,
			contentType:    "application/json",
			body:           `{"error":{"message":"throttled"}}`,
			wantErrContain: "throttled",
			wantFails:      1,
		},
		{
			name:           "http 503 records breaker failure",
			status:         http.StatusServiceUnavailable,
			contentType:    "text/plain",
			body:           "down",
			wantErrContain: "down",
			wantFails:      1,
		},
		{
			name:           "event error after partial output",
			status:         http.StatusOK,
			contentType:    "text/event-stream",
			body:           "data: {\"choices\":[{\"delta\":{\"content\":\"part\"}}]}\n\nevent: error\ndata: {\"error\":{\"message\":\"upstream boom\"}}\n\n",
			wantContent:    "part",
			wantErrContain: "upstream boom",
			wantFails:      1,
		},
		{
			name:           "inline json error event",
			status:         http.StatusOK,
			contentType:    "text/event-stream",
			body:           "data: {\"error\":{\"message\":\"inline err\"}}\n\n",
			wantErrContain: "inline err",
			wantFails:      1,
		},
		{
			name:        "malformed json event",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "data: {broken\n\n",
			wantErrIs:   ErrMalformedSSE,
			wantFails:   1,
		},
		{
			name:        "EOF without DONE after partial output",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "data: {\"choices\":[{\"delta\":{\"content\":\"part\"}}]}\n\n",
			wantContent: "part",
			wantErrIs:   ErrIncompleteUpstreamSSE,
			wantFails:   1,
		},
		{
			name:        "EOF after DONE without terminating blank line",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "data: [DONE]",
			wantErrIs:   ErrIncompleteUpstreamSSE,
			wantFails:   1,
		},
		{
			name:        "EOF after DONE with single newline but no blank line",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "data: [DONE]\n",
			wantErrIs:   ErrIncompleteUpstreamSSE,
			wantFails:   1,
		},
		{
			name:        "content event followed by EOF without blank line is not dispatched",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "data: {\"choices\":[{\"delta\":{\"content\":\"unterminated\"}}]}\n",
			wantErrIs:   ErrIncompleteUpstreamSSE,
			wantFails:   1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tracker := &trackingReadCloser{Reader: strings.NewReader(tc.body)}
			metrics := telemetry.NewMetricsCollector()
			reg := NewClusterRegistry(router.NewHashRing(16), metrics)
			reg.inferenceClient = &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					hdr := make(http.Header)
					hdr.Set("Content-Type", tc.contentType)
					return &http.Response{
						StatusCode: tc.status,
						Header:     hdr,
						Body:       tracker,
						Request:    req,
					}, nil
				}),
			}
			worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
			reg.RegisterWorker(worker)

			req := &scheduler.Request{
				ID:           "stream-err",
				Prompt:       "hi",
				Stream:       true,
				ResponseChan: make(chan scheduler.StreamChunk, 8),
				Context:      context.Background(),
			}
			metrics.IncActiveRequests()
			reg.ExecuteRequest(context.Background(), req)

			var chunks []scheduler.StreamChunk
			for ch := range req.ResponseChan {
				chunks = append(chunks, ch)
			}
			if len(chunks) == 0 {
				t.Fatal("expected at least terminal error chunk")
			}
			last := chunks[len(chunks)-1]
			if last.Err == nil || !last.IsLast {
				t.Fatalf("expected terminal error chunk, got %+v (all=%+v)", last, chunks)
			}
			if tc.wantErrIs != nil && !errors.Is(last.Err, tc.wantErrIs) {
				t.Fatalf("expected error %v, got %v", tc.wantErrIs, last.Err)
			}
			if tc.wantErrContain != "" && !strings.Contains(last.Err.Error(), tc.wantErrContain) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErrContain, last.Err)
			}
			if tc.wantContent != "" {
				if len(chunks) < 2 || chunks[0].Content != tc.wantContent {
					t.Fatalf("expected partial content %q before error, got %+v", tc.wantContent, chunks)
				}
			} else if len(chunks) != 1 {
				t.Fatalf("expected no non-error chunks dispatched, got %+v", chunks)
			}
			if got := tracker.closes.Load(); got != 1 {
				t.Fatalf("expected resp.Body.Close called once, got %d", got)
			}
			if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != tc.wantFails {
				t.Fatalf("expected failCount=%d, got %d", tc.wantFails, failCount)
			}
			if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
				t.Fatal("expected active counters balanced to 0")
			}
		})
	}
}

type blockingSSEReader struct {
	first     []byte
	sentFirst bool
	ctx       context.Context
	closed    atomic.Int64
	readWait  chan struct{}
	waitOnce  sync.Once
}

func (b *blockingSSEReader) Read(p []byte) (int, error) {
	if !b.sentFirst {
		b.sentFirst = true
		n := copy(p, b.first)
		return n, nil
	}
	b.waitOnce.Do(func() { close(b.readWait) })
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *blockingSSEReader) Close() error {
	b.closed.Add(1)
	return nil
}

func TestExecuteRequestRealStreamingCancellationAndTimeouts(t *testing.T) {
	t.Run("caller cancel mid-stream", func(t *testing.T) {
		var body *blockingSSEReader
		bodyReady := make(chan struct{})

		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.SetInferenceTimeout(5 * time.Second)
		reg.inferenceClient = &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				body = &blockingSSEReader{
					first:    []byte("data: {\"choices\":[{\"delta\":{\"content\":\"tok\"}}]}\n\n"),
					ctx:      req.Context(),
					readWait: make(chan struct{}),
				}
				close(bodyReady)
				hdr := make(http.Header)
				hdr.Set("Content-Type", "text/event-stream")
				return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: body, Request: req}, nil
			}),
		}
		worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
		reg.RegisterWorker(worker)

		reqCtx, cancel := context.WithCancel(context.Background())
		req := &scheduler.Request{
			ID:           "stream-cancel",
			Prompt:       "hi",
			Stream:       true,
			ResponseChan: make(chan scheduler.StreamChunk, 4),
			Context:      reqCtx,
		}
		metrics.IncActiveRequests()

		done := make(chan struct{})
		go func() {
			defer close(done)
			reg.ExecuteRequest(context.Background(), req)
		}()

		select {
		case <-bodyReady:
		case <-time.After(time.Second):
			cancel()
			t.Fatal("stream never started")
		}
		// Read first chunk then cancel while upstream read is blocked.
		first, ok := <-req.ResponseChan
		if !ok || first.Content != "tok" {
			cancel()
			t.Fatalf("expected first chunk 'tok', got ok=%v chunk=%+v", ok, first)
		}
		<-body.readWait
		cancel()

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("ExecuteRequest did not stop on stream cancellation")
		}
		if _, ok := <-req.ResponseChan; ok {
			t.Fatal("expected ResponseChan closed")
		}
		if got := body.closed.Load(); got != 1 {
			t.Fatalf("expected body closed once, got %d", got)
		}
		if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 0 {
			t.Fatalf("expected failCount=0 on caller cancel, got %d", failCount)
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})

	t.Run("caller deadline mid-stream does not trip breaker", func(t *testing.T) {
		bodyReady := make(chan *blockingSSEReader, 1)

		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.SetInferenceTimeout(5 * time.Second)
		reg.inferenceClient = &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				b := &blockingSSEReader{
					first:    []byte("data: {\"choices\":[{\"delta\":{\"content\":\"tok\"}}]}\n\n"),
					ctx:      req.Context(),
					readWait: make(chan struct{}),
				}
				bodyReady <- b
				hdr := make(http.Header)
				hdr.Set("Content-Type", "text/event-stream")
				return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: b, Request: req}, nil
			}),
		}
		worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
		reg.RegisterWorker(worker)

		reqCtx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		req := &scheduler.Request{
			ID:           "stream-caller-deadline",
			Prompt:       "hi",
			Stream:       true,
			ResponseChan: make(chan scheduler.StreamChunk, 4),
			Context:      reqCtx,
		}
		metrics.IncActiveRequests()

		done := make(chan struct{})
		go func() {
			defer close(done)
			reg.ExecuteRequest(context.Background(), req)
		}()

		var body *blockingSSEReader
		select {
		case body = <-bodyReady:
		case <-time.After(time.Second):
			cancel()
			t.Fatal("stream never started")
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("ExecuteRequest did not stop on caller deadline")
		}
		for range req.ResponseChan {
		}
		if got := body.closed.Load(); got != 1 {
			t.Fatalf("expected body closed once, got %d", got)
		}
		if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 0 {
			t.Fatalf("expected failCount=0 on caller deadline, got %d", failCount)
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})

	t.Run("registry inference timeout mid-stream records failure", func(t *testing.T) {
		bodyReady := make(chan *blockingSSEReader, 1)

		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.SetInferenceTimeout(80 * time.Millisecond)
		reg.inferenceClient = &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				b := &blockingSSEReader{
					first:    []byte("data: {\"choices\":[{\"delta\":{\"content\":\"tok\"}}]}\n\n"),
					ctx:      req.Context(),
					readWait: make(chan struct{}),
				}
				bodyReady <- b
				hdr := make(http.Header)
				hdr.Set("Content-Type", "text/event-stream")
				return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: b, Request: req}, nil
			}),
		}
		worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
		reg.RegisterWorker(worker)

		req := &scheduler.Request{
			ID:           "stream-reg-timeout",
			Prompt:       "hi",
			Stream:       true,
			ResponseChan: make(chan scheduler.StreamChunk, 4),
			Context:      context.Background(),
		}
		metrics.IncActiveRequests()

		done := make(chan struct{})
		go func() {
			defer close(done)
			reg.ExecuteRequest(context.Background(), req)
		}()

		var body *blockingSSEReader
		select {
		case body = <-bodyReady:
		case <-time.After(time.Second):
			t.Fatal("stream never started")
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("ExecuteRequest did not stop on registry timeout")
		}

		var chunks []scheduler.StreamChunk
		for ch := range req.ResponseChan {
			chunks = append(chunks, ch)
		}
		last := chunks[len(chunks)-1]
		if !errors.Is(last.Err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded error chunk, got %+v", chunks)
		}
		if got := body.closed.Load(); got != 1 {
			t.Fatalf("expected body closed once, got %d", got)
		}
		if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 1 {
			t.Fatalf("expected failCount=1 on registry timeout, got %d", failCount)
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})

	t.Run("blocked ResponseChan send unblocks on cancellation", func(t *testing.T) {
		bodyReady := make(chan *blockingSSEReader, 1)

		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.SetInferenceTimeout(5 * time.Second)
		reg.inferenceClient = &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				b := &blockingSSEReader{
					first:    []byte("data: {\"choices\":[{\"delta\":{\"content\":\"tok\"}}]}\n\n"),
					ctx:      req.Context(),
					readWait: make(chan struct{}),
				}
				bodyReady <- b
				hdr := make(http.Header)
				hdr.Set("Content-Type", "text/event-stream")
				return &http.Response{StatusCode: http.StatusOK, Header: hdr, Body: b, Request: req}, nil
			}),
		}
		worker := NewWorkerNode("Worker-1", "http://example.invalid", 16, false)
		reg.RegisterWorker(worker)

		reqCtx, cancel := context.WithCancel(context.Background())
		// Unbuffered channel guarantees send blocks until cancellation.
		req := &scheduler.Request{
			ID:           "stream-blocked-send",
			Prompt:       "hi",
			Stream:       true,
			ResponseChan: make(chan scheduler.StreamChunk),
			Context:      reqCtx,
		}
		metrics.IncActiveRequests()

		done := make(chan struct{})
		go func() {
			defer close(done)
			reg.ExecuteRequest(context.Background(), req)
		}()

		var body *blockingSSEReader
		select {
		case body = <-bodyReady:
		case <-time.After(time.Second):
			cancel()
			t.Fatal("stream never started")
		}
		// Wait until TTFT is recorded, meaning producer is about to block/blocked on send.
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
			t.Fatal("TTFT was not recorded before cancellation")
		}
		cancel()

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("ExecuteRequest did not unblock from blocked ResponseChan send")
		}
		if _, ok := <-req.ResponseChan; ok {
			t.Fatal("expected ResponseChan closed")
		}
		if got := body.closed.Load(); got != 1 {
			t.Fatalf("expected body closed once, got %d", got)
		}
		if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 0 {
			t.Fatalf("expected failCount=0 on caller cancel, got %d", failCount)
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})
}

func TestExecuteRequestRealConcurrentRequests(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p upstreamChatCompletionRequest
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		reply := "reply:" + p.Messages[0].Content
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]string{"role": "assistant", "content": reply}}},
			"usage":   map[string]int{"completion_tokens": 1},
		})
	}))
	defer srv.Close()

	metrics := telemetry.NewMetricsCollector()
	reg := NewClusterRegistry(router.NewHashRing(16), metrics)
	worker := NewWorkerNode("Worker-1", srv.URL, 64, false)
	reg.RegisterWorker(worker)

	const n = 16
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(id int) {
			defer wg.Done()
			prompt := fmt.Sprintf("msg-%d", id)
			req := &scheduler.Request{
				ID:           fmt.Sprintf("conc-%d", id),
				Prompt:       prompt,
				ResponseChan: make(chan scheduler.StreamChunk, 1),
				Context:      context.Background(),
			}
			metrics.IncActiveRequests()
			reg.ExecuteRequest(context.Background(), req)

			chunk, ok := <-req.ResponseChan
			if !ok || chunk.Err != nil || chunk.Content != "reply:"+prompt {
				t.Errorf("req %d unexpected result: ok=%v chunk=%+v", id, ok, chunk)
			}
		}(i)
	}
	wg.Wait()

	if ws := worker.Snapshot(); ws.ActiveRequests != 0 || ws.TotalRequests != n {
		t.Fatalf("unexpected worker snapshot: %+v", ws)
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != n {
		t.Fatalf("unexpected metrics snapshot: active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestPreExpiredSkipsWorkerSelectionAndCache(t *testing.T) {
	t.Run("empty registry closes without ErrNoAvailableWorkers", func(t *testing.T) {
		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)

		expiredCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		req := &scheduler.Request{
			ID:           "expired-no-workers",
			ResponseChan: make(chan scheduler.StreamChunk, 1),
			Context:      expiredCtx,
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)

		if ch, ok := <-req.ResponseChan; ok {
			t.Fatalf("expected closed empty ResponseChan, got %+v", ch)
		}
		if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
			t.Fatalf("expected active=0 ok=0, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
		}
	})

	t.Run("queued then expired before dequeue leaves worker and KV cache untouched", func(t *testing.T) {
		reg, worker, metrics := newTestRegistry(true)
		q := scheduler.NewBoundedQueue(4, metrics)

		reqCtx, cancel := context.WithCancel(context.Background())
		const prefixHash = uint64(0xdeadbeef)
		req := &scheduler.Request{
			ID:           "queued-expire",
			PrefixHash:   prefixHash,
			ResponseChan: make(chan scheduler.StreamChunk, 1),
			Context:      reqCtx,
		}
		metrics.IncActiveRequests()
		if err := q.Push(req); err != nil {
			t.Fatalf("push failed: %v", err)
		}

		// Expire while sitting in queue.
		cancel()
		dequeued := q.PopNowait()
		if dequeued == nil {
			t.Fatal("expected to dequeue expired request")
		}
		reg.ExecuteRequest(context.Background(), dequeued)

		if ch, ok := <-req.ResponseChan; ok {
			t.Fatalf("expected closed empty ResponseChan, got %+v", ch)
		}
		if ws := worker.Snapshot(); ws.ActiveRequests != 0 || ws.TotalRequests != 0 || ws.KVCacheHits != 0 {
			t.Fatalf("expected worker untouched, got %+v", ws)
		}
		if worker.CheckKVCache(prefixHash) {
			t.Fatal("expected KV cache not to be populated for expired request")
		}
		if _, failCount, _, _ := breakerSnapshot(worker.Breaker); failCount != 0 {
			t.Fatalf("expected failCount=0, got %d", failCount)
		}
		if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 || snap.KVCacheMisses != 0 {
			t.Fatalf("expected active=0 ok=0 kvMisses=0, got active=%d ok=%d misses=%d",
				snap.ActiveRequests, snap.SuccessfulRequests, snap.KVCacheMisses)
		}
	})
}

func TestRetryPolicyNormalization(t *testing.T) {
	def := DefaultRetryPolicy()
	if def.MaxAttempts != 1 || def.RetryTimeout || def.MaxRetryTokens != 20 || def.MinRetryReserve != 3 || def.MaxRetryRatio != 0.2 {
		t.Fatalf("unexpected default RetryPolicy: %+v", def)
	}

	got := normalizeRetryPolicy(RetryPolicy{
		MaxAttempts:     0,
		BaseBackoff:     -10 * time.Millisecond,
		MaxBackoff:      -5 * time.Millisecond,
		MaxRetryRatio:   math.NaN(),
		MinRetryReserve: 10,
		MaxRetryTokens:  4,
	})
	if got.MaxAttempts != 1 || got.BaseBackoff != 0 || got.MaxBackoff != 0 || got.MaxRetryRatio != 0 || got.MaxRetryTokens != 4 || got.MinRetryReserve != 4 {
		t.Fatalf("unexpected normalized policy: %+v", got)
	}

	clamped := normalizeRetryPolicy(RetryPolicy{
		MaxAttempts:     3,
		BaseBackoff:     50 * time.Millisecond,
		MaxBackoff:      20 * time.Millisecond,
		MaxRetryRatio:   math.Inf(1),
		MinRetryReserve: -1,
		MaxRetryTokens:  -2,
	})
	if clamped.BaseBackoff != 20*time.Millisecond || clamped.MaxBackoff != 20*time.Millisecond || clamped.MaxRetryRatio != 0 || clamped.MinRetryReserve != 0 || clamped.MaxRetryTokens != 0 {
		t.Fatalf("unexpected clamped policy: %+v", clamped)
	}

	// Zero ratio disables replenishment; zero max disables retries.
	zeroBudget := newRetryBudget(normalizeRetryPolicy(RetryPolicy{MaxAttempts: 3}))
	zeroBudget.RecordRequest()
	if zeroBudget.AllowRetry() {
		t.Fatal("expected zero retry budget to deny retries")
	}

	// Excessively large MaxAttempts must be bounded.
	huge := normalizeRetryPolicy(RetryPolicy{MaxAttempts: 1_000_000, MaxRetryTokens: 10, MinRetryReserve: 2})
	if huge.MaxAttempts != maxAllowedAttempts {
		t.Fatalf("expected huge MaxAttempts clamped to %d, got %d", maxAllowedAttempts, huge.MaxAttempts)
	}
	maxInt := normalizeRetryPolicy(RetryPolicy{MaxAttempts: math.MaxInt, MaxRetryTokens: 10, MinRetryReserve: 2})
	if maxInt.MaxAttempts != maxAllowedAttempts {
		t.Fatalf("expected math.MaxInt MaxAttempts clamped to %d, got %d", maxAllowedAttempts, maxInt.MaxAttempts)
	}
	exact := normalizeRetryPolicy(RetryPolicy{MaxAttempts: maxAllowedAttempts, MaxRetryTokens: 10, MinRetryReserve: 2})
	if exact.MaxAttempts != maxAllowedAttempts {
		t.Fatalf("expected MaxAttempts=%d preserved, got %d", maxAllowedAttempts, exact.MaxAttempts)
	}
	over := normalizeRetryPolicy(RetryPolicy{MaxAttempts: maxAllowedAttempts + 1, MaxRetryTokens: 10, MinRetryReserve: 2})
	if over.MaxAttempts != maxAllowedAttempts {
		t.Fatalf("expected MaxAttempts=%d clamped to %d, got %d", maxAllowedAttempts+1, maxAllowedAttempts, over.MaxAttempts)
	}
}

func TestRetryBudgetReplenishmentAndExhaustion(t *testing.T) {
	rb := newRetryBudget(normalizeRetryPolicy(RetryPolicy{
		MaxAttempts:     3,
		MaxRetryRatio:   0.5,
		MinRetryReserve: 1,
		MaxRetryTokens:  2,
	}))

	// Initial reserve = 1 token.
	if !rb.AllowRetry() {
		t.Fatal("expected initial reserve retry allowed")
	}
	if rb.AllowRetry() {
		t.Fatal("expected second retry denied with empty budget")
	}

	// Two logical requests add 0.5 + 0.5 = 1.0 token.
	rb.RecordRequest()
	if rb.AllowRetry() {
		t.Fatal("expected 0.5 token insufficient for retry")
	}
	rb.RecordRequest()
	if !rb.AllowRetry() {
		t.Fatal("expected 1.0 token sufficient for retry")
	}

	// Cap at MaxRetryTokens = 2.
	for i := 0; i < 20; i++ {
		rb.RecordRequest()
	}
	if !rb.AllowRetry() || !rb.AllowRetry() || rb.AllowRetry() {
		t.Fatal("expected exactly 2 retries from capped budget")
	}

	// Zero ratio disables replenishment.
	noReplenish := newRetryBudget(normalizeRetryPolicy(RetryPolicy{
		MaxAttempts:     3,
		MaxRetryRatio:   0,
		MinRetryReserve: 1,
		MaxRetryTokens:  5,
	}))
	noReplenish.RecordRequest()
	noReplenish.RecordRequest()
	if !noReplenish.AllowRetry() || noReplenish.AllowRetry() {
		t.Fatal("expected zero ratio to allow only initial reserve")
	}
}

func newTwoWorkerRetryRegistry(t *testing.T, handler1, handler2 http.HandlerFunc, policy RetryPolicy) (*ClusterRegistry, *WorkerNode, *WorkerNode, *telemetry.MetricsCollector) {
	t.Helper()
	srv1 := httptest.NewServer(handler1)
	srv2 := httptest.NewServer(handler2)
	t.Cleanup(srv1.Close)
	t.Cleanup(srv2.Close)

	metrics := telemetry.NewMetricsCollector()
	reg := NewClusterRegistry(router.NewHashRing(16), metrics)
	reg.SetRetryPolicy(policy)
	reg.randFloat64 = func() float64 { return 0 } // zero jitter for deterministic fast tests

	w1 := NewWorkerNode("Worker-1", srv1.URL, 16, false)
	w2 := NewWorkerNode("Worker-2", srv2.URL, 16, false)
	reg.RegisterWorker(w1)
	reg.RegisterWorker(w2)
	return reg, w1, w2, metrics
}

func okJSONHandler(reply string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]string{"role": "assistant", "content": reply}}},
			"usage":   map[string]int{"completion_tokens": 1},
		})
	}
}

func statusHandler(code int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}
}

func findPrefixForWorker(t *testing.T, reg *ClusterRegistry, wantWorkerID string) uint64 {
	t.Helper()
	for i := uint64(1); i < 10000; i++ {
		w, err := reg.SelectWorker(i, "prefix-hash")
		if err == nil && w.WorkerID == wantWorkerID {
			return i
		}
	}
	t.Fatalf("could not find prefix hash selecting %s", wantWorkerID)
	return 0
}

func TestExecuteRequestRetryFailoverOnRetryableStatuses(t *testing.T) {
	statuses := []int{
		http.StatusRequestTimeout,     // 408
		http.StatusTooManyRequests,    // 429
		http.StatusBadGateway,         // 502
		http.StatusServiceUnavailable, // 503
		http.StatusGatewayTimeout,     // 504
	}
	for _, code := range statuses {
		t.Run(fmt.Sprintf("status_%d", code), func(t *testing.T) {
			policy := DefaultRetryPolicy()
			policy.MaxAttempts = 2
			policy.BaseBackoff = time.Millisecond
			policy.MaxBackoff = time.Millisecond

			reg, w1, w2, metrics := newTwoWorkerRetryRegistry(
				t,
				statusHandler(code, `{"error":{"message":"transient"}}`),
				okJSONHandler("failover-ok"),
				policy,
			)
			prefix := findPrefixForWorker(t, reg, w1.WorkerID)
			req := &scheduler.Request{
				ID:           fmt.Sprintf("retry-%d", code),
				PrefixHash:   prefix,
				Prompt:       "hi",
				ResponseChan: make(chan scheduler.StreamChunk, 4),
				Context:      context.Background(),
			}
			metrics.IncActiveRequests()
			reg.ExecuteRequest(context.Background(), req)

			var chunks []scheduler.StreamChunk
			for ch := range req.ResponseChan {
				chunks = append(chunks, ch)
			}
			if len(chunks) != 1 || chunks[0].Err != nil || chunks[0].Content != "failover-ok" || chunks[0].WorkerID != w2.WorkerID {
				t.Fatalf("expected failover success on %s, got %+v", w2.WorkerID, chunks)
			}
			if _, fails, _, _ := breakerSnapshot(w1.Breaker); fails != 1 {
				t.Fatalf("expected w1 failCount=1, got %d", fails)
			}
			if w1.Snapshot().ActiveRequests != 0 || w2.Snapshot().ActiveRequests != 0 {
				t.Fatal("expected worker active counts balanced to 0")
			}
			if w1.Snapshot().TotalRequests != 1 || w2.Snapshot().TotalRequests != 1 {
				t.Fatalf("expected 1 attempt on each worker, got w1=%d w2=%d", w1.Snapshot().TotalRequests, w2.Snapshot().TotalRequests)
			}
			if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 {
				t.Fatalf("expected global active=0 ok=1, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
			}
		})
	}
}

func TestExecuteRequestRetryNonRetryableErrorsDoNotRetry(t *testing.T) {
	cases := []struct {
		name    string
		handler http.HandlerFunc
	}{
		{"http 500", statusHandler(http.StatusInternalServerError, `{"error":{"message":"bug"}}`)},
		{"http 400", statusHandler(http.StatusBadRequest, `{"error":{"message":"bad"}}`)},
		{"malformed json", statusHandler(http.StatusOK, `{bad-json`)},
		{"oversized body", statusHandler(http.StatusOK, strings.Repeat("x", maxUpstreamResponseBytes+10))},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			policy := DefaultRetryPolicy()
			policy.MaxAttempts = 3
			policy.BaseBackoff = time.Millisecond
			policy.MaxBackoff = time.Millisecond

			reg, w1, w2, metrics := newTwoWorkerRetryRegistry(t, tc.handler, okJSONHandler("should-not-run"), policy)
			prefix := findPrefixForWorker(t, reg, w1.WorkerID)
			req := &scheduler.Request{
				ID:           "no-retry",
				PrefixHash:   prefix,
				Prompt:       "hi",
				ResponseChan: make(chan scheduler.StreamChunk, 4),
				Context:      context.Background(),
			}
			metrics.IncActiveRequests()
			reg.ExecuteRequest(context.Background(), req)

			chunk, ok := <-req.ResponseChan
			if !ok || chunk.Err == nil {
				t.Fatalf("expected error chunk, got ok=%v chunk=%+v", ok, chunk)
			}
			if w1.Snapshot().TotalRequests != 1 || w2.Snapshot().TotalRequests != 0 {
				t.Fatalf("expected no retry, got w1=%d w2=%d", w1.Snapshot().TotalRequests, w2.Snapshot().TotalRequests)
			}
			if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
				t.Fatalf("expected global active=0 ok=0, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
			}
		})
	}
}

func TestExecuteRequestRetryExhaustionAndSingleWorker(t *testing.T) {
	t.Run("stops at MaxAttempts across multiple failing workers", func(t *testing.T) {
		var attempts atomic.Int64
		fail503 := func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		srv1 := httptest.NewServer(http.HandlerFunc(fail503))
		srv2 := httptest.NewServer(http.HandlerFunc(fail503))
		srv3 := httptest.NewServer(http.HandlerFunc(fail503))
		defer srv1.Close()
		defer srv2.Close()
		defer srv3.Close()

		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		policy := DefaultRetryPolicy()
		policy.MaxAttempts = 2
		policy.BaseBackoff = time.Millisecond
		policy.MaxBackoff = time.Millisecond
		reg.SetRetryPolicy(policy)
		reg.randFloat64 = func() float64 { return 0 }

		reg.RegisterWorker(NewWorkerNode("Worker-1", srv1.URL, 16, false))
		reg.RegisterWorker(NewWorkerNode("Worker-2", srv2.URL, 16, false))
		reg.RegisterWorker(NewWorkerNode("Worker-3", srv3.URL, 16, false))

		req := &scheduler.Request{
			ID:           "exhaust",
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 4),
			Context:      context.Background(),
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)

		chunk, ok := <-req.ResponseChan
		var upErr *UpstreamError
		if !ok || !errors.As(chunk.Err, &upErr) || upErr.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 UpstreamError, got ok=%v chunk=%+v", ok, chunk)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("expected exactly 2 attempts, got %d", got)
		}
		if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
			t.Fatalf("expected global active=0 ok=0, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
		}
	})

	t.Run("single worker stops immediately without retrying same worker", func(t *testing.T) {
		var attempts atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		policy := DefaultRetryPolicy()
		policy.MaxAttempts = 3
		policy.BaseBackoff = time.Millisecond
		policy.MaxBackoff = time.Millisecond
		reg.SetRetryPolicy(policy)
		reg.RegisterWorker(NewWorkerNode("Worker-1", srv.URL, 16, false))

		req := &scheduler.Request{
			ID:           "single-worker",
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 4),
			Context:      context.Background(),
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)

		chunk, ok := <-req.ResponseChan
		if !ok || chunk.Err == nil {
			t.Fatalf("expected error chunk, got ok=%v chunk=%+v", ok, chunk)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("expected single worker attempted only once, got %d", got)
		}
		if metrics.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected ActiveRequests=0")
		}
	})
}

func TestExecuteRequestRetryStreamingRules(t *testing.T) {
	t.Run("retries 503 before any chunk without duplicate tokens", func(t *testing.T) {
		policy := DefaultRetryPolicy()
		policy.MaxAttempts = 2
		policy.BaseBackoff = time.Millisecond
		policy.MaxBackoff = time.Millisecond

		reg, w1, w2, metrics := newTwoWorkerRetryRegistry(
			t,
			statusHandler(http.StatusServiceUnavailable, "busy"),
			func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"clean\"}}]}\n\ndata: [DONE]\n\n")
			},
			policy,
		)
		prefix := findPrefixForWorker(t, reg, w1.WorkerID)
		req := &scheduler.Request{
			ID:           "stream-retry-ok",
			PrefixHash:   prefix,
			Prompt:       "hi",
			Stream:       true,
			ResponseChan: make(chan scheduler.StreamChunk, 8),
			Context:      context.Background(),
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)

		var chunks []scheduler.StreamChunk
		for ch := range req.ResponseChan {
			chunks = append(chunks, ch)
		}
		if len(chunks) != 2 || chunks[0].Content != "clean" || !chunks[1].IsLast || chunks[1].Err != nil {
			t.Fatalf("expected clean failover stream, got %+v", chunks)
		}
		if w1.Snapshot().TotalRequests != 1 || w2.Snapshot().TotalRequests != 1 {
			t.Fatalf("expected w1=1 w2=1, got w1=%d w2=%d", w1.Snapshot().TotalRequests, w2.Snapshot().TotalRequests)
		}
		if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 {
			t.Fatalf("expected active=0 ok=1, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
		}
	})

	t.Run("does not retry after content chunk emitted", func(t *testing.T) {
		policy := DefaultRetryPolicy()
		policy.MaxAttempts = 2
		policy.BaseBackoff = time.Millisecond
		policy.MaxBackoff = time.Millisecond

		reg, w1, w2, metrics := newTwoWorkerRetryRegistry(
			t,
			func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"part\"}}]}\n\nevent: error\ndata: {\"error\":{\"message\":\"mid-stream\"}}\n\n")
			},
			func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"dup\"}}]}\n\ndata: [DONE]\n\n")
			},
			policy,
		)
		prefix := findPrefixForWorker(t, reg, w1.WorkerID)
		req := &scheduler.Request{
			ID:           "stream-no-replay",
			PrefixHash:   prefix,
			Prompt:       "hi",
			Stream:       true,
			ResponseChan: make(chan scheduler.StreamChunk, 8),
			Context:      context.Background(),
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)

		var chunks []scheduler.StreamChunk
		for ch := range req.ResponseChan {
			chunks = append(chunks, ch)
		}
		if len(chunks) != 2 || chunks[0].Content != "part" || chunks[1].Err == nil {
			t.Fatalf("expected partial chunk then error without replay, got %+v", chunks)
		}
		if w1.Snapshot().TotalRequests != 1 || w2.Snapshot().TotalRequests != 0 {
			t.Fatalf("expected no retry after emitted chunk, got w1=%d w2=%d", w1.Snapshot().TotalRequests, w2.Snapshot().TotalRequests)
		}
		if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
			t.Fatalf("expected active=0 ok=0, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
		}
	})
}

func TestExecuteRequestRetryBackoffDeadlineAndBudget(t *testing.T) {
	t.Run("skips retry when backoff exceeds remaining deadline", func(t *testing.T) {
		policy := DefaultRetryPolicy()
		policy.MaxAttempts = 2
		policy.BaseBackoff = 200 * time.Millisecond
		policy.MaxBackoff = 200 * time.Millisecond

		reg, w1, w2, metrics := newTwoWorkerRetryRegistry(t, statusHandler(http.StatusServiceUnavailable, "busy"), okJSONHandler("ok"), policy)
		reg.randFloat64 = func() float64 { return 1.0 }
		prefix := findPrefixForWorker(t, reg, w1.WorkerID)

		reqCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		req := &scheduler.Request{
			ID:           "backoff-deadline",
			PrefixHash:   prefix,
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 4),
			Context:      reqCtx,
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)

		chunk, ok := <-req.ResponseChan
		var upErr *UpstreamError
		if !ok || !errors.As(chunk.Err, &upErr) || upErr.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("expected immediate 503 when backoff exceeds deadline, got ok=%v chunk=%+v", ok, chunk)
		}
		if w2.Snapshot().TotalRequests != 0 {
			t.Fatal("expected w2 not attempted when backoff exceeded remaining deadline")
		}
		if metrics.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected ActiveRequests=0")
		}
	})

	t.Run("cancellation during backoff stops promptly without breaker failure on w2", func(t *testing.T) {
		policy := DefaultRetryPolicy()
		policy.MaxAttempts = 2
		policy.BaseBackoff = 500 * time.Millisecond
		policy.MaxBackoff = 500 * time.Millisecond

		reg, w1, w2, metrics := newTwoWorkerRetryRegistry(t, statusHandler(http.StatusServiceUnavailable, "busy"), okJSONHandler("ok"), policy)
		reg.randFloat64 = func() float64 { return 1.0 }
		prefix := findPrefixForWorker(t, reg, w1.WorkerID)

		reqCtx, cancel := context.WithCancel(context.Background())
		req := &scheduler.Request{
			ID:           "backoff-cancel",
			PrefixHash:   prefix,
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 4),
			Context:      reqCtx,
		}
		metrics.IncActiveRequests()

		done := make(chan struct{})
		go func() {
			defer close(done)
			reg.ExecuteRequest(context.Background(), req)
		}()

		// Wait until w1 has returned 503 and ExecuteRequest is sleeping in backoff.
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			if _, fails, _, _ := breakerSnapshot(w1.Breaker); fails == 1 {
				break
			}
			runtime.Gosched()
		}
		cancel()

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("ExecuteRequest did not stop promptly on cancellation during backoff")
		}
		if ch, ok := <-req.ResponseChan; ok {
			t.Fatalf("expected closed empty ResponseChan on cancel, got %+v", ch)
		}
		if w2.Snapshot().TotalRequests != 0 {
			t.Fatal("expected w2 never called after backoff cancel")
		}
		if _, fails, _, _ := breakerSnapshot(w2.Breaker); fails != 0 {
			t.Fatalf("expected w2 failCount=0, got %d", fails)
		}
		if metrics.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected ActiveRequests=0")
		}
	})

	t.Run("retry budget prevents storm when exhausted", func(t *testing.T) {
		policy := RetryPolicy{
			MaxAttempts:     2,
			BaseBackoff:     time.Millisecond,
			MaxBackoff:      time.Millisecond,
			MaxRetryRatio:   0,
			MinRetryReserve: 1,
			MaxRetryTokens:  1,
		}
		reg, w1, w2, metrics := newTwoWorkerRetryRegistry(t, statusHandler(http.StatusServiceUnavailable, "busy"), okJSONHandler("ok"), policy)
		prefix := findPrefixForWorker(t, reg, w1.WorkerID)

		// First request consumes the single reserve token and succeeds on w2.
		r1 := &scheduler.Request{ID: "budget-1", PrefixHash: prefix, Prompt: "hi", ResponseChan: make(chan scheduler.StreamChunk, 4), Context: context.Background()}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), r1)
		c1 := <-r1.ResponseChan
		if c1.Err != nil || c1.Content != "ok" {
			t.Fatalf("expected first request to succeed via retry, got %+v", c1)
		}

		// Second request cannot retry because budget is exhausted (ratio=0).
		r2 := &scheduler.Request{ID: "budget-2", PrefixHash: prefix, Prompt: "hi", ResponseChan: make(chan scheduler.StreamChunk, 4), Context: context.Background()}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), r2)
		c2 := <-r2.ResponseChan
		if c2.Err == nil {
			t.Fatalf("expected second request to fail with budget exhausted, got %+v", c2)
		}
		if w2.Snapshot().TotalRequests != 1 {
			t.Fatalf("expected w2 called only once before budget exhaustion, got %d", w2.Snapshot().TotalRequests)
		}
		if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 {
			t.Fatalf("expected active=0 ok=1, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
		}
	})

	t.Run("RetryTimeout gates registry inference timeout retries", func(t *testing.T) {
		slow := func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
		}

		pOff := DefaultRetryPolicy()
		pOff.MaxAttempts = 2
		pOff.BaseBackoff = time.Millisecond
		pOff.MaxBackoff = time.Millisecond
		pOff.RetryTimeout = false

		regOff, w1Off, w2Off, mOff := newTwoWorkerRetryRegistry(t, slow, okJSONHandler("ok"), pOff)
		regOff.SetInferenceTimeout(50 * time.Millisecond)
		prefixOff := findPrefixForWorker(t, regOff, w1Off.WorkerID)
		rOff := &scheduler.Request{ID: "timeout-no-retry", PrefixHash: prefixOff, Prompt: "hi", ResponseChan: make(chan scheduler.StreamChunk, 4), Context: context.Background()}
		mOff.IncActiveRequests()
		regOff.ExecuteRequest(context.Background(), rOff)
		if c := <-rOff.ResponseChan; !errors.Is(c.Err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded without retry, got %+v", c)
		}
		if w2Off.Snapshot().TotalRequests != 0 {
			t.Fatal("expected w2 not called when RetryTimeout=false")
		}

		pOn := pOff
		pOn.RetryTimeout = true
		regOn, w1On, w2On, mOn := newTwoWorkerRetryRegistry(t, slow, okJSONHandler("retried-ok"), pOn)
		regOn.SetInferenceTimeout(50 * time.Millisecond)
		prefixOn := findPrefixForWorker(t, regOn, w1On.WorkerID)
		rOn := &scheduler.Request{ID: "timeout-retry", PrefixHash: prefixOn, Prompt: "hi", ResponseChan: make(chan scheduler.StreamChunk, 4), Context: context.Background()}
		mOn.IncActiveRequests()
		regOn.ExecuteRequest(context.Background(), rOn)
		if c := <-rOn.ResponseChan; c.Err != nil || c.Content != "retried-ok" {
			t.Fatalf("expected timeout retry success on w2, got %+v", c)
		}
		if w2On.Snapshot().TotalRequests != 1 {
			t.Fatalf("expected w2 called once when RetryTimeout=true, got %d", w2On.Snapshot().TotalRequests)
		}
		if mOff.Snapshot().ActiveRequests != 0 || mOn.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})
}

func TestExecuteRequestRetryTransportErrorAndConcurrency(t *testing.T) {
	// Closed server guarantees real net.OpError (connection refused).
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close()

	liveSrv := httptest.NewServer(okJSONHandler("live-ok"))
	defer liveSrv.Close()

	metrics := telemetry.NewMetricsCollector()
	reg := NewClusterRegistry(router.NewHashRing(16), metrics)
	policy := DefaultRetryPolicy()
	policy.MaxAttempts = 2
	policy.BaseBackoff = time.Millisecond
	policy.MaxBackoff = time.Millisecond
	policy.MinRetryReserve = 20
	policy.MaxRetryTokens = 20
	reg.SetRetryPolicy(policy)
	reg.randFloat64 = func() float64 { return 0 }

	wDead := NewWorkerNode("Worker-1", deadURL, 32, false)
	wLive := NewWorkerNode("Worker-2", liveSrv.URL, 32, false)
	reg.RegisterWorker(wDead)
	reg.RegisterWorker(wLive)

	const n = 16
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(id int) {
			defer wg.Done()
			req := &scheduler.Request{
				ID:           fmt.Sprintf("retry-conc-%d", id),
				PrefixHash:   uint64(id + 1),
				Prompt:       "hi",
				ResponseChan: make(chan scheduler.StreamChunk, 4),
				Context:      context.Background(),
			}
			metrics.IncActiveRequests()
			reg.ExecuteRequest(context.Background(), req)
			chunk, ok := <-req.ResponseChan
			if !ok || chunk.Err != nil || chunk.Content != "live-ok" {
				t.Errorf("req %d unexpected result: ok=%v chunk=%+v", id, ok, chunk)
			}
		}(i)
	}
	wg.Wait()

	if wDead.Snapshot().ActiveRequests != 0 || wLive.Snapshot().ActiveRequests != 0 {
		t.Fatal("expected worker active counters balanced to 0")
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != n {
		t.Fatalf("expected active=0 ok=%d, got active=%d ok=%d", n, snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestUnavailableBeforeDispatchDoesNotRecordBreakerFailure(t *testing.T) {
	t.Run("already open breaker via runAttempt leaves breaker and counters unchanged", func(t *testing.T) {
		srv := httptest.NewServer(okJSONHandler("should-not-be-called"))
		defer srv.Close()

		metrics := telemetry.NewMetricsCollector()
		reg := NewClusterRegistry(router.NewHashRing(16), metrics)
		w := NewWorkerNode("Worker-1", srv.URL, 32, false)
		w.Breaker.Trip()
		stateBefore, failsBefore, _, changedBefore := breakerSnapshot(w.Breaker)

		req := &scheduler.Request{
			ID:           "open-breaker-runattempt",
			PrefixHash:   42,
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 4),
			Context:      context.Background(),
		}
		emitted := false
		err := reg.runAttempt(context.Background(), w, req, time.Now(), &emitted)
		if !errors.Is(err, ErrWorkerUnavailable) {
			t.Fatalf("expected ErrWorkerUnavailable, got %v", err)
		}
		if emitted {
			t.Fatal("expected emitted=false")
		}

		stateAfter, failsAfter, _, changedAfter := breakerSnapshot(w.Breaker)
		if stateAfter != stateBefore || failsAfter != failsBefore || !changedAfter.Equal(changedBefore) {
			t.Fatalf("expected breaker unchanged (%s,%d,%v), got (%s,%d,%v)",
				stateBefore, failsBefore, changedBefore, stateAfter, failsAfter, changedAfter)
		}
		if ws := w.Snapshot(); ws.ActiveRequests != 0 || ws.TotalRequests != 0 {
			t.Fatalf("expected worker active=0 total=0, got %+v", ws)
		}
		if w.CheckKVCache(42) {
			t.Fatal("expected KV cache untouched when worker unavailable before dispatch")
		}
	})

	t.Run("TOCTOU simulated failure on real worker fails over without breaker failure", func(t *testing.T) {
		policy := DefaultRetryPolicy()
		policy.MaxAttempts = 2
		policy.BaseBackoff = time.Millisecond
		policy.MaxBackoff = time.Millisecond

		reg, w1, w2, metrics := newTwoWorkerRetryRegistry(t, okJSONHandler("from-w1"), okJSONHandler("from-w2"), policy)
		prefix := findPrefixForWorker(t, reg, w1.WorkerID)

		// Set simulatedFailure directly so w1 remains selectable (breaker still Healthy),
		// exercising ExecuteRequest -> selectWorkerExcluding -> runAttempt pre-dispatch guard.
		w1.mu.Lock()
		w1.simulatedFailure = true
		w1.mu.Unlock()

		req := &scheduler.Request{
			ID:           "toctou-failover",
			PrefixHash:   prefix,
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 4),
			Context:      context.Background(),
		}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), req)

		chunk, ok := <-req.ResponseChan
		if !ok || chunk.Err != nil || chunk.Content != "from-w2" {
			t.Fatalf("expected failover to w2, got ok=%v chunk=%+v", ok, chunk)
		}
		if state, fails, _, _ := breakerSnapshot(w1.Breaker); state != StateHealthy || fails != 0 {
			t.Fatalf("expected w1 breaker untouched (Healthy, 0), got (%s, %d)", state, fails)
		}
		if ws := w1.Snapshot(); ws.ActiveRequests != 0 || ws.TotalRequests != 0 {
			t.Fatalf("expected w1 active=0 total=0, got %+v", ws)
		}
		if ws := w2.Snapshot(); ws.ActiveRequests != 0 || ws.TotalRequests != 1 {
			t.Fatalf("expected w2 active=0 total=1, got %+v", ws)
		}
		if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 {
			t.Fatalf("expected global active=0 ok=1, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
		}
	})
}

func TestExecuteRequestRetryRoundRobinPreflightDoesNotSkip(t *testing.T) {
	srv1 := httptest.NewServer(okJSONHandler("from-w1"))
	defer srv1.Close()
	srv2 := httptest.NewServer(statusHandler(http.StatusServiceUnavailable, "busy"))
	defer srv2.Close()
	srv3 := httptest.NewServer(okJSONHandler("from-w3"))
	defer srv3.Close()

	metrics := telemetry.NewMetricsCollector()
	reg := NewClusterRegistry(router.NewHashRing(16), metrics)
	policy := DefaultRetryPolicy()
	policy.MaxAttempts = 2
	policy.BaseBackoff = time.Millisecond
	policy.MaxBackoff = time.Millisecond
	reg.SetRetryPolicy(policy)
	reg.randFloat64 = func() float64 { return 0 }

	w1 := NewWorkerNode("Worker-1", srv1.URL, 32, false)
	w2 := NewWorkerNode("Worker-2", srv2.URL, 32, false)
	w3 := NewWorkerNode("Worker-3", srv3.URL, 32, false)
	reg.RegisterWorker(w1)
	reg.RegisterWorker(w2)
	reg.RegisterWorker(w3)

	// With roundRobinIdx=0 and [w1,w2,w3]:
	// Attempt 1 increments idx 0->1 -> picks healthyWorkers[1%3] = w2 (503).
	// Preflight must NOT increment idx (stays 1).
	// Attempt 2 increments idx 1->2 -> picks healthy([w1,w3])[2%2] = w1 ("from-w1").
	// A mutating preflight would have consumed idx=2 and picked w3 instead.
	req := &scheduler.Request{
		ID:              "rr-preflight",
		RoutingStrategy: "round-robin",
		Prompt:          "hi",
		ResponseChan:    make(chan scheduler.StreamChunk, 4),
		Context:         context.Background(),
	}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), req)

	chunk, ok := <-req.ResponseChan
	if !ok || chunk.Err != nil || chunk.Content != "from-w1" {
		t.Fatalf("expected failover to w1 without skipping, got ok=%v chunk=%+v", ok, chunk)
	}
	if got := atomic.LoadUint64(&reg.roundRobinIdx); got != 2 {
		t.Fatalf("expected exactly 2 round-robin selections, got %d", got)
	}
	if w1.Snapshot().TotalRequests != 1 || w2.Snapshot().TotalRequests != 1 || w3.Snapshot().TotalRequests != 0 {
		t.Fatalf("unexpected worker request counts: w1=%d w2=%d w3=%d",
			w1.Snapshot().TotalRequests, w2.Snapshot().TotalRequests, w3.Snapshot().TotalRequests)
	}
	if w1.Snapshot().ActiveRequests != 0 || w2.Snapshot().ActiveRequests != 0 || w3.Snapshot().ActiveRequests != 0 {
		t.Fatal("expected all worker active counters balanced to 0")
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 {
		t.Fatalf("expected global active=0 ok=1, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestExecuteRequestConcurrentSetRetryPolicy(t *testing.T) {
	pEnabled := DefaultRetryPolicy()
	pEnabled.MaxAttempts = 2
	pEnabled.BaseBackoff = time.Millisecond
	pEnabled.MaxBackoff = time.Millisecond
	pEnabled.MinRetryReserve = 10
	pEnabled.MaxRetryTokens = 10

	pDisabled := DefaultRetryPolicy()
	pDisabled.MaxAttempts = 1
	pDisabled.MaxRetryTokens = 0

	reg, w1, w2, metrics := newTwoWorkerRetryRegistry(t, statusHandler(http.StatusServiceUnavailable, "busy"), okJSONHandler("ok"), pEnabled)
	// Keep w1 selectable throughout so concurrent readers continuously exercise retry/budget paths.
	w1.Breaker = NewCircuitBreaker(1000)
	prefix := findPrefixForWorker(t, reg, w1.WorkerID)

	const readers = 12
	const iters = 4
	stopWriters := make(chan struct{})
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for i := 0; ; i++ {
			select {
			case <-stopWriters:
				return
			default:
			}
			if i%2 == 0 {
				reg.SetRetryPolicy(pDisabled)
			} else {
				reg.SetRetryPolicy(pEnabled)
			}
			runtime.Gosched()
		}
	}()

	var wg sync.WaitGroup
	wg.Add(readers)
	for i := 0; i < readers; i++ {
		go func(id int) {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				req := &scheduler.Request{
					ID:           fmt.Sprintf("policy-race-%d-%d", id, j),
					PrefixHash:   prefix,
					Prompt:       "hi",
					ResponseChan: make(chan scheduler.StreamChunk, 4),
					Context:      context.Background(),
				}
				metrics.IncActiveRequests()
				reg.ExecuteRequest(context.Background(), req)
				chunk, ok := <-req.ResponseChan
				if !ok {
					t.Errorf("req %s received closed empty channel", req.ID)
					continue
				}
				if chunk.Err != nil {
					var upErr *UpstreamError
					if !errors.As(chunk.Err, &upErr) || upErr.StatusCode != http.StatusServiceUnavailable {
						t.Errorf("req %s unexpected error: %v", req.ID, chunk.Err)
					}
				} else if chunk.Content != "ok" {
					t.Errorf("req %s unexpected content: %q", req.ID, chunk.Content)
				}
				if _, stillOpen := <-req.ResponseChan; stillOpen {
					t.Errorf("req %s expected ResponseChan closed", req.ID)
				}
			}
		}(i)
	}
	wg.Wait()
	close(stopWriters)
	writerWG.Wait()

	if w1.Snapshot().ActiveRequests != 0 || w2.Snapshot().ActiveRequests != 0 {
		t.Fatal("expected worker active counters balanced to 0")
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 {
		t.Fatalf("expected global active=0, got %d", snap.ActiveRequests)
	}
}

func TestIsRetryableUpstreamErrorURLError(t *testing.T) {
	permanent := errors.New("x509: certificate signed by unknown authority")
	cases := []struct {
		name         string
		err          error
		retryTimeout bool
		want         bool
	}{
		{
			name:         "url.Error wrapping permanent error is not retryable",
			err:          &url.Error{Op: "Post", URL: "https://worker/v1/chat/completions", Err: permanent},
			retryTimeout: false,
			want:         false,
		},
		{
			name:         "url.Error wrapping permanent error stays non-retryable with RetryTimeout",
			err:          &url.Error{Op: "Post", URL: "https://worker/v1/chat/completions", Err: permanent},
			retryTimeout: true,
			want:         false,
		},
		{
			name:         "url.Error wrapping nil is not retryable",
			err:          &url.Error{Op: "Post", URL: "https://worker/v1/chat/completions", Err: nil},
			retryTimeout: true,
			want:         false,
		},
		{
			name:         "url.Error wrapping context.Canceled is not retryable",
			err:          &url.Error{Op: "Post", URL: "http://worker/v1/chat/completions", Err: context.Canceled},
			retryTimeout: true,
			want:         false,
		},
		{
			name:         "url.Error wrapping DeadlineExceeded respects RetryTimeout=false",
			err:          &url.Error{Op: "Post", URL: "http://worker/v1/chat/completions", Err: context.DeadlineExceeded},
			retryTimeout: false,
			want:         false,
		},
		{
			name:         "url.Error wrapping DeadlineExceeded respects RetryTimeout=true",
			err:          &url.Error{Op: "Post", URL: "http://worker/v1/chat/completions", Err: context.DeadlineExceeded},
			retryTimeout: true,
			want:         true,
		},
		{
			name:         "url.Error wrapping net.OpError is retryable",
			err:          &url.Error{Op: "Post", URL: "http://worker/v1/chat/completions", Err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}},
			retryTimeout: false,
			want:         true,
		},
		{
			name:         "url.Error wrapping io.EOF is retryable",
			err:          &url.Error{Op: "Post", URL: "http://worker/v1/chat/completions", Err: io.EOF},
			retryTimeout: false,
			want:         true,
		},
		{
			name:         "url.Error wrapping io.ErrUnexpectedEOF is retryable",
			err:          &url.Error{Op: "Post", URL: "http://worker/v1/chat/completions", Err: io.ErrUnexpectedEOF},
			retryTimeout: false,
			want:         true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRetryableUpstreamError(tc.err, tc.retryTimeout); got != tc.want {
				t.Fatalf("isRetryableUpstreamError(%v, %v) = %v, want %v", tc.err, tc.retryTimeout, got, tc.want)
			}
		})
	}
}

func TestSelectWorkerSkipsSaturatedAndReturnsOverloaded(t *testing.T) {
	strategies := []string{"prefix-hash", "round-robin", "random"}
	for _, strategy := range strategies {
		t.Run(strategy, func(t *testing.T) {
			reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
			w1 := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 1, false)
			w2 := NewWorkerNode("Worker-2", "http://127.0.0.1:9002", 1, false)
			reg.RegisterWorker(w1)
			reg.RegisterWorker(w2)

			if !w1.TryIncActive() {
				t.Fatal("expected w1 slot")
			}
			got, err := reg.SelectWorker(42, strategy)
			if err != nil || got.WorkerID != "Worker-2" {
				t.Fatalf("expected fallback to Worker-2 when Worker-1 saturated, got w=%v err=%v", got, err)
			}

			if !w2.TryIncActive() {
				t.Fatal("expected w2 slot")
			}
			if _, err := reg.SelectWorker(42, strategy); !errors.Is(err, ErrWorkerOverloaded) {
				t.Fatalf("expected ErrWorkerOverloaded when all healthy workers saturated, got %v", err)
			}

			// When breakers are tripped (not saturated), ErrWorkerOverloaded must not be returned.
			w1.DecActiveWithOutcome(0, OutcomeCancelled)
			w2.DecActiveWithOutcome(0, OutcomeCancelled)
			w1.Breaker.Trip()
			w2.Breaker.Trip()
			if _, err := reg.SelectWorker(42, strategy); err == nil || errors.Is(err, ErrWorkerOverloaded) {
				t.Fatalf("expected unavailable error (not ErrWorkerOverloaded) when all breakers tripped, got %v", err)
			}
		})
	}
}

func TestExecuteRequestWorkerSaturationDoesNotTripBreakerOrBurnBudget(t *testing.T) {
	policy := RetryPolicy{
		MaxAttempts:     2,
		BaseBackoff:     time.Millisecond,
		MaxBackoff:      time.Millisecond,
		MaxRetryRatio:   0,
		MinRetryReserve: 1,
		MaxRetryTokens:  1,
	}

	reg, w1, w2, metrics := newTwoWorkerRetryRegistry(t, statusHandler(http.StatusServiceUnavailable, "busy"), okJSONHandler("ok"), policy)
	w2.MaxConcurrent = 1
	prefix := findPrefixForWorker(t, reg, w1.WorkerID)

	// Saturate w2 before sending request 1. w1 returns 503, and retry preflight must
	// see w2 has no capacity and stop WITHOUT consuming the single retry token.
	if !w2.TryIncActive() {
		t.Fatal("expected to hold w2 slot")
	}

	r1 := &scheduler.Request{ID: "sat-no-budget-burn", PrefixHash: prefix, Prompt: "hi", ResponseChan: make(chan scheduler.StreamChunk, 4), Context: context.Background()}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), r1)
	c1 := <-r1.ResponseChan
	var upErr *UpstreamError
	if !errors.As(c1.Err, &upErr) || upErr.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 without retry when sibling saturated, got %+v", c1)
	}
	if _, fails, _, _ := breakerSnapshot(w2.Breaker); fails != 0 {
		t.Fatalf("expected w2 breaker untouched, got fails=%d", fails)
	}

	// Free w2's slot: the preserved retry token must now allow request 2 to fail over and succeed.
	w2.DecActiveWithOutcome(0, OutcomeCancelled)
	r2 := &scheduler.Request{ID: "sat-budget-preserved", PrefixHash: prefix, Prompt: "hi", ResponseChan: make(chan scheduler.StreamChunk, 4), Context: context.Background()}
	metrics.IncActiveRequests()
	reg.ExecuteRequest(context.Background(), r2)
	c2 := <-r2.ResponseChan
	if c2.Err != nil || c2.Content != "ok" {
		t.Fatalf("expected preserved retry token to succeed on w2, got %+v", c2)
	}
	if metrics.Snapshot().ActiveRequests != 0 || w1.Snapshot().ActiveRequests != 0 || w2.Snapshot().ActiveRequests != 0 {
		t.Fatal("expected all active counters balanced to 0")
	}
}

func TestExecuteRequestRunAttemptOverloadedSkipsBreakerAndKVCache(t *testing.T) {
	srv := httptest.NewServer(okJSONHandler("unreachable"))
	defer srv.Close()

	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	w := NewWorkerNode("Worker-1", srv.URL, 1, false)
	if !w.TryIncActive() {
		t.Fatal("expected to saturate worker")
	}
	defer w.DecActiveWithOutcome(0, OutcomeCancelled)

	req := &scheduler.Request{ID: "overloaded", PrefixHash: 99, Prompt: "hi", ResponseChan: make(chan scheduler.StreamChunk, 2), Context: context.Background()}
	emitted := false
	err := reg.runAttempt(context.Background(), w, req, time.Now(), &emitted)
	if !errors.Is(err, ErrWorkerOverloaded) {
		t.Fatalf("expected ErrWorkerOverloaded, got %v", err)
	}
	if state, fails, _, _ := breakerSnapshot(w.Breaker); state != StateHealthy || fails != 0 {
		t.Fatalf("expected breaker untouched, got (%s, %d)", state, fails)
	}
	if ws := w.Snapshot(); ws.ActiveRequests != 1 || ws.TotalRequests != 1 {
		t.Fatalf("expected active=1 total=1 unchanged, got %+v", ws)
	}
	if w.CheckKVCache(99) {
		t.Fatal("expected KV cache untouched when slot acquisition fails")
	}
}

func TestClusterRegistrySetMaxConnsPerHost(t *testing.T) {
	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	tr0 := reg.inferenceClient.Transport.(*http.Transport)
	if tr0.MaxConnsPerHost != 0 {
		t.Fatalf("expected default MaxConnsPerHost=0, got %d", tr0.MaxConnsPerHost)
	}

	reg.SetMaxConnsPerHost(8)
	tr1 := reg.inferenceClient.Transport.(*http.Transport)
	if tr1.MaxConnsPerHost != 8 {
		t.Fatalf("expected MaxConnsPerHost=8, got %d", tr1.MaxConnsPerHost)
	}
	if tr0.MaxConnsPerHost != 0 {
		t.Fatal("expected prior transport instance not mutated in place")
	}

	reg.SetMaxConnsPerHost(-5)
	tr2 := reg.inferenceClient.Transport.(*http.Transport)
	if tr2.MaxConnsPerHost != 0 {
		t.Fatalf("expected negative MaxConnsPerHost clamped to 0, got %d", tr2.MaxConnsPerHost)
	}
}

func TestClusterRegistryTryRegisterWorkerValidationAndDeduplication(t *testing.T) {
	ring := router.NewHashRing(16)
	reg := NewClusterRegistry(ring, telemetry.NewMetricsCollector())

	// Nil and blank IDs must fail with ErrInvalidWorker without mutating state.
	for _, invalid := range []*WorkerNode{
		nil,
		{WorkerID: "", URL: "http://127.0.0.1:9001", Breaker: NewCircuitBreaker(5)},
		{WorkerID: "   \t\n", URL: "http://127.0.0.1:9001", Breaker: NewCircuitBreaker(5)},
	} {
		if err := reg.TryRegisterWorker(invalid); !errors.Is(err, ErrInvalidWorker) {
			t.Fatalf("expected ErrInvalidWorker for %+v, got %v", invalid, err)
		}
		reg.RegisterWorker(invalid)
	}
	if len(reg.GetAllWorkers()) != 0 || len(reg.Snapshots()) != 0 || len(ring.Workers()) != 0 {
		t.Fatal("expected invalid registrations not to mutate registry or ring")
	}

	// Valid WorkerID with surrounding whitespace is preserved verbatim (not trimmed).
	spaced := NewWorkerNode(" Worker-Spaced ", "http://127.0.0.1:9000", 16, false)
	if err := reg.TryRegisterWorker(spaced); err != nil {
		t.Fatalf("expected valid spaced ID accepted, got %v", err)
	}
	if got, ok := reg.GetWorker(" Worker-Spaced "); !ok || got.WorkerID != " Worker-Spaced " {
		t.Fatalf("expected verbatim WorkerID preserved, got ok=%v worker=%+v", ok, got)
	}
	reg.UnregisterWorker(" Worker-Spaced ")

	// Register Worker-1, then re-register replacement with same ID.
	w1Old := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 16, false)
	w1New := NewWorkerNode("Worker-1", "http://127.0.0.1:9101", 32, false)
	if err := reg.TryRegisterWorker(w1Old); err != nil {
		t.Fatalf("register w1Old failed: %v", err)
	}
	if err := reg.TryRegisterWorker(w1New); err != nil {
		t.Fatalf("re-register w1New failed: %v", err)
	}

	all := reg.GetAllWorkers()
	if len(all) != 1 || all[0] != w1New || all[0].URL != "http://127.0.0.1:9101" {
		t.Fatalf("expected single replacement Worker-1 in GetAllWorkers, got %+v", all)
	}
	snaps := reg.Snapshots()
	if len(snaps) != 1 || snaps[0].ID != "Worker-1" || snaps[0].URL != "http://127.0.0.1:9101" {
		t.Fatalf("expected single replacement Worker-1 in Snapshots, got %+v", snaps)
	}
	if rw := ring.Workers(); len(rw) != 1 || rw[0] != "Worker-1" {
		t.Fatalf("expected single Worker-1 in ring, got %v", rw)
	}
	selected, err := reg.SelectWorker(42, "prefix-hash")
	if err != nil || selected != w1New {
		t.Fatalf("expected SelectWorker to return replacement pointer, got w=%+v err=%v", selected, err)
	}
	rrSelected, err := reg.SelectWorker(42, "round-robin")
	if err != nil || rrSelected != w1New {
		t.Fatalf("expected round-robin to return replacement pointer, got w=%+v err=%v", rrSelected, err)
	}
}

func TestClusterRegistryUnregisterWorkerEmptyAndUnknown(t *testing.T) {
	ring := router.NewHashRing(16)
	reg := NewClusterRegistry(ring, telemetry.NewMetricsCollector())

	// Unregister on empty registry must not panic.
	reg.UnregisterWorker("")
	reg.UnregisterWorker("does-not-exist")

	w1 := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 16, false)
	w2 := NewWorkerNode("Worker-2", "http://127.0.0.1:9002", 16, false)
	reg.RegisterWorker(w1)
	reg.RegisterWorker(w2)

	// Unknown and empty unregister must leave existing membership intact.
	reg.UnregisterWorker("")
	reg.UnregisterWorker("Worker-999")
	if len(reg.GetAllWorkers()) != 2 || len(ring.Workers()) != 2 {
		t.Fatal("expected unknown/empty unregister to preserve existing workers")
	}

	// Remove Worker-1 cleanly and repeat removal safely.
	reg.UnregisterWorker("Worker-1")
	reg.UnregisterWorker("Worker-1")
	if _, ok := reg.GetWorker("Worker-1"); ok {
		t.Fatal("expected Worker-1 removed from map")
	}
	all := reg.GetAllWorkers()
	if len(all) != 1 || all[0].WorkerID != "Worker-2" {
		t.Fatalf("expected only Worker-2 remaining, got %+v", all)
	}
	if rw := ring.Workers(); len(rw) != 1 || rw[0] != "Worker-2" {
		t.Fatalf("expected only Worker-2 in ring, got %v", rw)
	}

	// Remove final worker and unregister once more on empty registry.
	reg.UnregisterWorker("Worker-2")
	reg.UnregisterWorker("Worker-2")
	if len(reg.GetAllWorkers()) != 0 || len(reg.Snapshots()) != 0 || len(ring.Workers()) != 0 {
		t.Fatal("expected empty registry and ring after removing all workers")
	}
}

func TestClusterRegistryConcurrentMembershipMutations(t *testing.T) {
	ring := router.NewHashRing(16)
	reg := NewClusterRegistry(ring, telemetry.NewMetricsCollector())

	const totalWorkers = 8
	var wg sync.WaitGroup

	// Concurrent writers registering, replacing, and unregistering workers.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for step := 0; step < 50; step++ {
				id := fmt.Sprintf("Worker-%d", (gid+step)%totalWorkers)
				if step%3 == 0 {
					reg.UnregisterWorker(id)
					continue
				}
				url := fmt.Sprintf("http://127.0.0.1:%d", 9000+gid*100+step)
				_ = reg.TryRegisterWorker(NewWorkerNode(id, url, 16, false))
			}
		}(i)
	}

	// Concurrent readers inspecting membership and routing.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for step := 0; step < 50; step++ {
				_ = reg.GetAllWorkers()
				_ = reg.Snapshots()
				_, _ = reg.SelectWorker(uint64(gid*100+step), "prefix-hash")
				_, _ = reg.SelectWorker(uint64(gid*100+step), "round-robin")
			}
		}(i)
	}

	wg.Wait()

	// Verify exact bijection and zero duplicates across map, list, snapshots, and ring.
	all := reg.GetAllWorkers()
	snaps := reg.Snapshots()
	ringWorkers := ring.Workers()

	seenList := make(map[string]int, len(all))
	for _, w := range all {
		seenList[w.WorkerID]++
		if seenList[w.WorkerID] > 1 {
			t.Fatalf("duplicate worker %s in workerList", w.WorkerID)
		}
		if got, ok := reg.GetWorker(w.WorkerID); !ok || got != w {
			t.Fatalf("map/list mismatch for %s", w.WorkerID)
		}
	}

	seenSnaps := make(map[string]int, len(snaps))
	for _, s := range snaps {
		seenSnaps[s.ID]++
		if seenSnaps[s.ID] > 1 {
			t.Fatalf("duplicate worker %s in Snapshots", s.ID)
		}
		if seenList[s.ID] != 1 {
			t.Fatalf("snapshot contains worker %s missing from workerList", s.ID)
		}
	}

	seenRing := make(map[string]int, len(ringWorkers))
	for _, id := range ringWorkers {
		seenRing[id]++
		if seenRing[id] > 1 {
			t.Fatalf("duplicate worker %s in ring", id)
		}
		if seenList[id] != 1 {
			t.Fatalf("unregistered worker %s remains in ring", id)
		}
	}

	if len(seenList) != len(seenSnaps) || len(seenList) != len(seenRing) {
		t.Fatalf("membership view mismatch: list=%d snaps=%d ring=%d",
			len(seenList), len(seenSnaps), len(seenRing))
	}

	// Unregister all workers we ever touched and confirm none remain.
	for i := 0; i < totalWorkers; i++ {
		reg.UnregisterWorker(fmt.Sprintf("Worker-%d", i))
	}
	if len(reg.GetAllWorkers()) != 0 || len(reg.Snapshots()) != 0 || len(ring.Workers()) != 0 {
		t.Fatalf("expected empty views after cleanup: list=%d snaps=%d ring=%d",
			len(reg.GetAllWorkers()), len(reg.Snapshots()), len(ring.Workers()))
	}
}

func TestClusterRegistryTryRegisterWorkerURLValidation(t *testing.T) {
	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())

	// Valid http/https URLs must be accepted and preserved verbatim.
	for _, validURL := range []string{
		"http://127.0.0.1:9001",
		"https://gpu-worker.internal:8443/v1",
		"http://worker-1",
	} {
		w := NewWorkerNode("W-"+validURL, validURL, 8, false)
		if err := reg.TryRegisterWorker(w); err != nil {
			t.Fatalf("expected valid URL %q accepted, got %v", validURL, err)
		}
		got, ok := reg.GetWorker(w.WorkerID)
		if !ok || got.URL != validURL {
			t.Fatalf("expected URL %q preserved verbatim, got ok=%v url=%q", validURL, ok, got.URL)
		}
	}

	// Mock and real workers alike must reject invalid URLs with ErrInvalidWorker.
	for _, isMock := range []bool{false, true} {
		for _, badURL := range []string{
			"",
			"   ",
			" http://127.0.0.1:9001",
			"http://127.0.0.1:9001 ",
			"ftp://127.0.0.1:9001",
			"HTTP://127.0.0.1:9001",
			"/relative/path",
			"http:///missing-host",
			"http://:8080",
			"http://127.0.0.1:abc",
			"http://127.0.0.1:0",
			"http://127.0.0.1:70000",
			"http://bad host",
			"http://worker:",
			"http://[::1]:",
			"http://[::1",
			"http://[invalid]:8080",
		} {
			w := NewWorkerNode("bad-worker", badURL, 8, isMock)
			if err := reg.TryRegisterWorker(w); !errors.Is(err, ErrInvalidWorker) {
				t.Fatalf("isMock=%v url=%q: expected ErrInvalidWorker, got %v", isMock, badURL, err)
			}
		}
	}
	if _, ok := reg.GetWorker("bad-worker"); ok {
		t.Fatal("invalid URL worker must not be registered")
	}
}

func TestClusterRegistryDrainingSelectionPreflightAndRunAttempt(t *testing.T) {
	t.Run("all routing strategies exclude draining and return ErrNoAvailableWorkers when all draining", func(t *testing.T) {
		for _, strategy := range []string{"prefix-hash", "round-robin", "random"} {
			t.Run(strategy, func(t *testing.T) {
				reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
				w1 := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 8, false)
				w2 := NewWorkerNode("Worker-2", "http://127.0.0.1:9002", 8, false)
				reg.RegisterWorker(w1)
				reg.RegisterWorker(w2)

				if err := reg.SetWorkerDraining("Worker-1", true); err != nil {
					t.Fatalf("SetWorkerDraining failed: %v", err)
				}
				got, err := reg.SelectWorker(42, strategy)
				if err != nil || got.WorkerID != "Worker-2" {
					t.Fatalf("expected Worker-2 when Worker-1 draining, got w=%v err=%v", got, err)
				}

				if err := reg.SetWorkerDraining("Worker-2", true); err != nil {
					t.Fatalf("SetWorkerDraining w2 failed: %v", err)
				}
				if _, err := reg.SelectWorker(42, strategy); !errors.Is(err, ErrNoAvailableWorkers) {
					t.Fatalf("expected ErrNoAvailableWorkers when all workers draining, got %v", err)
				}
			})
		}
	})

	t.Run("preflight skips draining sibling without burning retry budget", func(t *testing.T) {
		policy := RetryPolicy{
			MaxAttempts:     2,
			BaseBackoff:     time.Millisecond,
			MaxBackoff:      time.Millisecond,
			MaxRetryRatio:   0,
			MinRetryReserve: 1,
			MaxRetryTokens:  1,
		}
		reg, w1, w2, metrics := newTwoWorkerRetryRegistry(t, statusHandler(http.StatusServiceUnavailable, "busy"), okJSONHandler("ok"), policy)
		prefix := findPrefixForWorker(t, reg, w1.WorkerID)
		w2.SetDraining(true)

		r1 := &scheduler.Request{ID: "drain-preflight-1", PrefixHash: prefix, Prompt: "hi", ResponseChan: make(chan scheduler.StreamChunk, 4), Context: context.Background()}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), r1)
		c1 := <-r1.ResponseChan
		var upErr *UpstreamError
		if !errors.As(c1.Err, &upErr) || upErr.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 without retry when sibling draining, got %+v", c1)
		}
		if w2.Snapshot().TotalRequests != 0 {
			t.Fatal("expected draining w2 never called")
		}

		// Undrain w2: preserved retry token must now succeed.
		if err := reg.SetWorkerDraining(w2.WorkerID, false); err != nil {
			t.Fatalf("undrain w2 failed: %v", err)
		}
		r2 := &scheduler.Request{ID: "drain-preflight-2", PrefixHash: prefix, Prompt: "hi", ResponseChan: make(chan scheduler.StreamChunk, 4), Context: context.Background()}
		metrics.IncActiveRequests()
		reg.ExecuteRequest(context.Background(), r2)
		c2 := <-r2.ResponseChan
		if c2.Err != nil || c2.Content != "ok" {
			t.Fatalf("expected preserved retry token to succeed on undrained w2, got %+v", c2)
		}
		if metrics.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected global ActiveRequests=0")
		}
	})

	t.Run("runAttempt returns ErrWorkerDraining without breaker or KV cache mutation", func(t *testing.T) {
		srv := httptest.NewServer(okJSONHandler("unreachable"))
		defer srv.Close()

		reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
		w := NewWorkerNode("Worker-1", srv.URL, 8, false)
		w.SetDraining(true)

		req := &scheduler.Request{ID: "drain-run", PrefixHash: 77, Prompt: "hi", ResponseChan: make(chan scheduler.StreamChunk, 2), Context: context.Background()}
		emitted := false
		err := reg.runAttempt(context.Background(), w, req, time.Now(), &emitted)
		if !errors.Is(err, ErrWorkerDraining) {
			t.Fatalf("expected ErrWorkerDraining, got %v", err)
		}
		if !isRetryableUpstreamError(err, false) {
			t.Fatal("expected ErrWorkerDraining classified as retryable pre-dispatch error")
		}
		if state, fails, _, _ := breakerSnapshot(w.Breaker); state != StateHealthy || fails != 0 {
			t.Fatalf("expected breaker untouched, got (%s, %d)", state, fails)
		}
		if w.Snapshot().ActiveRequests != 0 || w.CheckKVCache(77) {
			t.Fatal("expected ActiveRequests=0 and KV cache untouched")
		}
	})

	t.Run("concurrent DrainWorker and ExecuteRequest balances counters without breaker failures", func(t *testing.T) {
		policy := DefaultRetryPolicy()
		policy.MaxAttempts = 2
		policy.BaseBackoff = time.Millisecond
		policy.MaxBackoff = time.Millisecond
		policy.MinRetryReserve = 16
		policy.MaxRetryTokens = 16

		reg, w1, w2, metrics := newTwoWorkerRetryRegistry(t, okJSONHandler("from-w1"), okJSONHandler("from-w2"), policy)
		prefix := findPrefixForWorker(t, reg, w1.WorkerID)

		const callers = 16
		start := make(chan struct{})
		drainDone := make(chan error, 1)
		var wg sync.WaitGroup
		wg.Add(callers)

		for i := 0; i < callers; i++ {
			go func(id int) {
				defer wg.Done()
				<-start
				req := &scheduler.Request{
					ID:           fmt.Sprintf("drain-race-%d", id),
					PrefixHash:   prefix,
					Prompt:       "hi",
					ResponseChan: make(chan scheduler.StreamChunk, 4),
					Context:      context.Background(),
				}
				metrics.IncActiveRequests()
				reg.ExecuteRequest(context.Background(), req)
				chunk, ok := <-req.ResponseChan
				if !ok || chunk.Err != nil || (chunk.Content != "from-w1" && chunk.Content != "from-w2") {
					t.Errorf("req %d unexpected result: ok=%v chunk=%+v", id, ok, chunk)
				}
			}(i)
		}

		go func() {
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			drainDone <- reg.DrainWorker(ctx, w1.WorkerID, false)
		}()

		close(start)
		wg.Wait()

		select {
		case err := <-drainDone:
			if err != nil {
				t.Fatalf("expected nil DrainWorker error, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("DrainWorker did not complete after concurrent requests finished")
		}
		if !w1.IsDraining() {
			t.Fatal("expected w1 marked draining")
		}
		if _, fails, _, _ := breakerSnapshot(w1.Breaker); fails != 0 {
			t.Fatalf("expected w1 failCount=0 during drain, got %d", fails)
		}
		if _, fails, _, _ := breakerSnapshot(w2.Breaker); fails != 0 {
			t.Fatalf("expected w2 failCount=0 during drain, got %d", fails)
		}
		if w1.Snapshot().ActiveRequests != 0 || w2.Snapshot().ActiveRequests != 0 {
			t.Fatalf("expected worker active counters at 0, got w1=%d w2=%d",
				w1.Snapshot().ActiveRequests, w2.Snapshot().ActiveRequests)
		}
		if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != callers {
			t.Fatalf("expected active=0 ok=%d, got active=%d ok=%d", callers, snap.ActiveRequests, snap.SuccessfulRequests)
		}
	})

	t.Run("ErrWorkerDraining triggers retry exclusion and failover to healthy sibling", func(t *testing.T) {
		// Note: ExecuteRequest's selectWorkerExcluding -> runAttempt gap has no
		// production test hook to pause deterministically between the two calls.
		// Verify the exact retry-loop sequence directly with zero upstream requests
		// hitting the draining worker:
		//   1. runAttempt on draining w1 returns ErrWorkerDraining (no HTTP, no breaker failure).
		//   2. isRetryableUpstreamError classifies it retryable.
		//   3. Adding w1 to excluded lets preflight and selection choose w2 cleanly.
		//   4. runAttempt on w2 succeeds, leaving w1 untouched.
		var w1Hits atomic.Int64
		w1Handler := func(w http.ResponseWriter, r *http.Request) {
			w1Hits.Add(1)
			okJSONHandler("from-w1")(w, r)
		}
		policy := DefaultRetryPolicy()
		policy.MaxAttempts = 2
		policy.BaseBackoff = time.Millisecond
		policy.MaxBackoff = time.Millisecond
		policy.MinRetryReserve = 2
		policy.MaxRetryTokens = 2

		reg, w1, w2, metrics := newTwoWorkerRetryRegistry(t, w1Handler, okJSONHandler("from-w2"), policy)
		prefix := findPrefixForWorker(t, reg, w1.WorkerID)
		req := &scheduler.Request{
			ID:           "drain-retry-seq",
			PrefixHash:   prefix,
			Prompt:       "hi",
			ResponseChan: make(chan scheduler.StreamChunk, 4),
			Context:      context.Background(),
		}

		// Simulate w1 turning draining immediately after selection.
		w1.SetDraining(true)
		emitted := false
		err1 := reg.runAttempt(context.Background(), w1, req, time.Now(), &emitted)
		if !errors.Is(err1, ErrWorkerDraining) {
			t.Fatalf("expected ErrWorkerDraining from runAttempt, got %v", err1)
		}
		if !isRetryableUpstreamError(err1, policy.RetryTimeout) {
			t.Fatal("expected ErrWorkerDraining to be retryable")
		}
		if emitted {
			t.Fatal("expected no chunk emitted from draining worker")
		}

		excluded := map[string]struct{}{w1.WorkerID: {}}
		if !reg.hasAvailableWorkerExcluding(excluded) {
			t.Fatal("expected eligible sibling w2 available during retry preflight")
		}
		nextWorker, selErr := reg.selectWorkerExcluding(req.PrefixHash, "prefix-hash", excluded)
		if selErr != nil || nextWorker != w2 {
			t.Fatalf("expected retry selection to pick w2, got w=%v err=%v", nextWorker, selErr)
		}
		if err2 := reg.runAttempt(context.Background(), nextWorker, req, time.Now(), &emitted); err2 != nil {
			t.Fatalf("expected retry attempt on w2 to succeed, got %v", err2)
		}

		chunk, ok := <-req.ResponseChan
		if !ok || chunk.Err != nil || chunk.Content != "from-w2" {
			t.Fatalf("expected failover response from w2, got ok=%v chunk=%+v", ok, chunk)
		}
		if w1Hits.Load() != 0 {
			t.Fatalf("expected zero upstream requests to draining w1, got %d", w1Hits.Load())
		}
		if state, fails, _, _ := breakerSnapshot(w1.Breaker); state != StateHealthy || fails != 0 {
			t.Fatalf("expected w1 breaker untouched, got (%s, %d)", state, fails)
		}
		if w1.Snapshot().ActiveRequests != 0 || w1.Snapshot().TotalRequests != 0 {
			t.Fatalf("expected w1 active=0 total=0, got %+v", w1.Snapshot())
		}
		if w2.Snapshot().ActiveRequests != 0 || w2.Snapshot().TotalRequests != 1 {
			t.Fatalf("expected w2 active=0 total=1, got %+v", w2.Snapshot())
		}
		if metrics.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected global ActiveRequests=0")
		}
	})

	t.Run("SetWorkerDraining unknown returns ErrWorkerNotFound and undrain preserves dead breaker", func(t *testing.T) {
		reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
		if err := reg.SetWorkerDraining("missing", true); !errors.Is(err, ErrWorkerNotFound) {
			t.Fatalf("expected ErrWorkerNotFound, got %v", err)
		}
		w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 8, false)
		w.Breaker.Trip()
		reg.RegisterWorker(w)
		if err := reg.SetWorkerDraining("Worker-1", true); err != nil {
			t.Fatalf("drain failed: %v", err)
		}
		if err := reg.SetWorkerDraining("Worker-1", false); err != nil {
			t.Fatalf("undrain failed: %v", err)
		}
		if w.IsDraining() || w.Breaker.State() != StateDead {
			t.Fatalf("expected undrain only clears drain flag, got draining=%v state=%s", w.IsDraining(), w.Breaker.State())
		}
	})
}

func TestClusterRegistryDrainWorkerLifecycleAndPointerIdentity(t *testing.T) {
	t.Run("unknown worker returns ErrWorkerNotFound", func(t *testing.T) {
		reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
		if err := reg.DrainWorker(context.Background(), "missing", true); !errors.Is(err, ErrWorkerNotFound) {
			t.Fatalf("expected ErrWorkerNotFound, got %v", err)
		}
	})

	t.Run("zero active requests drains immediately and unregisters when requested", func(t *testing.T) {
		ring := router.NewHashRing(16)
		reg := NewClusterRegistry(ring, telemetry.NewMetricsCollector())
		w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 8, false)
		reg.RegisterWorker(w)

		if err := reg.DrainWorker(context.Background(), "Worker-1", true); err != nil {
			t.Fatalf("DrainWorker failed: %v", err)
		}
		if !w.IsDraining() {
			t.Fatal("expected drained worker marked draining")
		}
		if _, ok := reg.GetWorker("Worker-1"); ok || len(ring.Workers()) != 0 {
			t.Fatal("expected worker unregistered from registry and ring")
		}
	})

	t.Run("active request completes drain with unregister=false", func(t *testing.T) {
		reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
		w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 8, false)
		reg.RegisterWorker(w)
		if !w.TryIncActive() {
			t.Fatal("expected to hold active slot")
		}

		drainDone := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			drainDone <- reg.DrainWorker(ctx, "Worker-1", false)
		}()

		deadline := time.Now().Add(time.Second)
		for !w.IsDraining() && time.Now().Before(deadline) {
			runtime.Gosched()
		}
		if !w.IsDraining() {
			w.DecActiveWithOutcome(0, OutcomeCancelled)
			t.Fatal("expected worker marked draining")
		}
		if _, err := reg.SelectWorker(42, "prefix-hash"); !errors.Is(err, ErrNoAvailableWorkers) {
			w.DecActiveWithOutcome(0, OutcomeCancelled)
			t.Fatalf("expected draining worker excluded from selection, got %v", err)
		}

		w.DecActiveWithOutcome(0, OutcomeSuccess)
		select {
		case err := <-drainDone:
			if err != nil {
				t.Fatalf("expected nil DrainWorker error, got %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("DrainWorker did not finish after active slot released")
		}

		got, ok := reg.GetWorker("Worker-1")
		if !ok || got != w {
			t.Fatalf("expected Worker-1 to remain registered with unregister=false, got ok=%v worker=%+v", ok, got)
		}
		if !w.IsDraining() {
			t.Fatal("expected Worker-1 to remain marked draining")
		}
	})

	t.Run("already cancelled context completes immediately when idle and returns Canceled when active", func(t *testing.T) {
		reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
		wIdle := NewWorkerNode("Worker-Idle", "http://127.0.0.1:9001", 8, false)
		wBusy := NewWorkerNode("Worker-Busy", "http://127.0.0.1:9002", 8, false)
		reg.RegisterWorker(wIdle)
		reg.RegisterWorker(wBusy)
		if !wBusy.TryIncActive() {
			t.Fatal("expected to hold slot on wBusy")
		}
		defer wBusy.DecActiveWithOutcome(0, OutcomeCancelled)

		cancelledCtx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := reg.DrainWorker(cancelledCtx, "Worker-Idle", false); err != nil {
			t.Fatalf("expected nil when idle worker drained with pre-cancelled ctx, got %v", err)
		}
		if !wIdle.IsDraining() {
			t.Fatal("expected wIdle marked draining")
		}
		if err := reg.DrainWorker(cancelledCtx, "Worker-Busy", true); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled when busy worker drained with pre-cancelled ctx, got %v", err)
		}
		if !wBusy.IsDraining() {
			t.Fatal("expected wBusy retained as draining on cancel")
		}
		if _, ok := reg.GetWorker("Worker-Busy"); !ok {
			t.Fatal("expected wBusy not unregistered on cancel")
		}
	})

	t.Run("timeout retains drain flag and does not unregister", func(t *testing.T) {
		reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
		w := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 8, false)
		reg.RegisterWorker(w)
		if !w.TryIncActive() {
			t.Fatal("expected to hold slot")
		}
		defer w.DecActiveWithOutcome(0, OutcomeCancelled)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		err := reg.DrainWorker(ctx, "Worker-1", true)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
		if !w.IsDraining() {
			t.Fatal("expected worker to remain draining after timeout")
		}
		if _, ok := reg.GetWorker("Worker-1"); !ok {
			t.Fatal("expected worker NOT unregistered on drain timeout")
		}
	})

	t.Run("replacement rejected while draining and pointer identity protects new worker", func(t *testing.T) {
		ring := router.NewHashRing(16)
		reg := NewClusterRegistry(ring, telemetry.NewMetricsCollector())
		wOld := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 8, false)
		wNew := NewWorkerNode("Worker-1", "http://127.0.0.1:9101", 8, false)
		reg.RegisterWorker(wOld)
		if !wOld.TryIncActive() {
			t.Fatal("expected to hold slot on wOld")
		}

		drainDone := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			drainDone <- reg.DrainWorker(ctx, "Worker-1", true)
		}()

		// Wait deterministically for wOld to be marked draining.
		deadline := time.Now().Add(time.Second)
		for !wOld.IsDraining() && time.Now().Before(deadline) {
			runtime.Gosched()
		}
		if !wOld.IsDraining() {
			wOld.DecActiveWithOutcome(0, OutcomeCancelled)
			t.Fatal("wOld was never marked draining")
		}

		// Attempting to replace while draining must fail with ErrWorkerDraining.
		if err := reg.TryRegisterWorker(wNew); !errors.Is(err, ErrWorkerDraining) {
			wOld.DecActiveWithOutcome(0, OutcomeCancelled)
			t.Fatalf("expected ErrWorkerDraining when replacing draining worker, got %v", err)
		}

		// Unregister old worker explicitly and register replacement while drain is still waiting.
		reg.UnregisterWorker("Worker-1")
		if err := reg.TryRegisterWorker(wNew); err != nil {
			wOld.DecActiveWithOutcome(0, OutcomeCancelled)
			t.Fatalf("register wNew after unregister failed: %v", err)
		}

		// Release wOld's in-flight slot: drain completes without unregistering wNew!
		wOld.DecActiveWithOutcome(0, OutcomeSuccess)
		select {
		case err := <-drainDone:
			if err != nil {
				t.Fatalf("expected nil drain error, got %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("DrainWorker did not finish after wOld slot released")
		}

		got, ok := reg.GetWorker("Worker-1")
		if !ok || got != wNew {
			t.Fatalf("expected replacement wNew to remain registered, got ok=%v worker=%+v", ok, got)
		}
		if wNew.IsDraining() {
			t.Fatal("expected replacement wNew not marked draining")
		}
		if rw := ring.Workers(); len(rw) != 1 || rw[0] != "Worker-1" {
			t.Fatalf("expected Worker-1 to remain in ring, got %v", rw)
		}
	})
}

func TestClusterHealthCheckConfigValidation(t *testing.T) {
	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	if err := reg.SetHealthCheckConfig(0, time.Second, 4); !errors.Is(err, ErrInvalidHealthConfig) {
		t.Fatalf("expected ErrInvalidHealthConfig for 0 interval, got %v", err)
	}
	if err := reg.SetHealthCheckConfig(time.Second, -time.Millisecond, 4); !errors.Is(err, ErrInvalidHealthConfig) {
		t.Fatalf("expected ErrInvalidHealthConfig for negative timeout, got %v", err)
	}
	if err := reg.SetHealthCheckConfig(time.Second, time.Second, 0); !errors.Is(err, ErrInvalidHealthConfig) {
		t.Fatalf("expected ErrInvalidHealthConfig for 0 concurrency, got %v", err)
	}
	if err := reg.SetHealthCheckConfig(50*time.Millisecond, 200*time.Millisecond, 2); err != nil {
		t.Fatalf("expected valid config accepted, got %v", err)
	}
	iv, to, mc, _ := reg.snapshotHealthConfig()
	if iv != 50*time.Millisecond || to != 200*time.Millisecond || mc != 2 {
		t.Fatalf("unexpected health config: interval=%v timeout=%v maxConc=%d", iv, to, mc)
	}
}

func TestClusterPingAllWorkersParallelBoundedAndSkipsDraining(t *testing.T) {
	slowEntered := make(chan struct{}, 1)
	slowRelease := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(slowRelease) }) }
	t.Cleanup(releaseFn)

	var drainingHits atomic.Int64
	var activePings atomic.Int64
	var maxPings atomic.Int64

	track := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			curr := activePings.Add(1)
			for {
				prev := maxPings.Load()
				if curr <= prev || maxPings.CompareAndSwap(prev, curr) {
					break
				}
			}
			defer activePings.Add(-1)
			next(w, r)
		}
	}

	slowSrv := httptest.NewServer(track(func(w http.ResponseWriter, r *http.Request) {
		select {
		case slowEntered <- struct{}{}:
		default:
		}
		select {
		case <-slowRelease:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer slowSrv.Close()

	fastHits := make(chan struct{}, 8)
	fastSrv := httptest.NewServer(track(func(w http.ResponseWriter, r *http.Request) {
		fastHits <- struct{}{}
		w.WriteHeader(http.StatusOK)
	}))
	defer fastSrv.Close()

	drainSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		drainingHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer drainSrv.Close()

	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	if err := reg.SetHealthCheckConfig(time.Second, 2*time.Second, 2); err != nil {
		t.Fatalf("SetHealthCheckConfig failed: %v", err)
	}

	wSlow := NewWorkerNode("Worker-Slow", slowSrv.URL, 8, false)
	wFast1 := NewWorkerNode("Worker-Fast-1", fastSrv.URL, 8, false)
	wFast2 := NewWorkerNode("Worker-Fast-2", fastSrv.URL, 8, false)
	wDrain := NewWorkerNode("Worker-Drain", drainSrv.URL, 8, false)
	wDrain.SetDraining(true)

	reg.RegisterWorker(wSlow)
	reg.RegisterWorker(wFast1)
	reg.RegisterWorker(wFast2)
	reg.RegisterWorker(wDrain)

	done := make(chan struct{})
	go func() {
		defer close(done)
		reg.pingAllWorkers(context.Background())
	}()

	// Healthy siblings must be pinged while Worker-Slow is still blocked!
	select {
	case <-slowEntered:
	case <-time.After(time.Second):
		releaseFn()
		t.Fatal("slow worker ping never started")
	}
	for i := 0; i < 2; i++ {
		select {
		case <-fastHits:
		case <-time.After(time.Second):
			releaseFn()
			t.Fatalf("fast sibling %d was blocked behind slow worker ping", i+1)
		}
	}

	releaseFn()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("pingAllWorkers did not finish after releasing slow worker")
	}

	if got := maxPings.Load(); got > 2 {
		t.Fatalf("expected ping concurrency <= 2, got %d", got)
	}
	if drainingHits.Load() != 0 {
		t.Fatalf("expected draining worker skipped by pingAllWorkers, got %d hits", drainingHits.Load())
	}
	if !wDrain.IsDraining() {
		t.Fatal("expected draining flag preserved")
	}
}

func TestClusterPingAllWorkersTTLMarksDeadWithoutUnregisterOrDraining(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	reg.SetWorkerTTL(30 * time.Second)
	reg.httpClient = srv.Client()

	wStale := NewWorkerNode("Worker-Stale", srv.URL, 8, false)
	wStale.Breaker.nowFunc = func() time.Time { return now }
	wStale.Breaker.SetOpenTimeout(10 * time.Second)

	wDrain := NewWorkerNode("Worker-Drain", srv.URL, 8, false)
	wDrain.Breaker.nowFunc = func() time.Time { return now }
	wDrain.SetDraining(true)

	reg.RegisterWorker(wStale)
	reg.RegisterWorker(wDrain)
	if !wStale.TryIncActive() {
		t.Fatal("expected to hold active slot on wStale")
	}
	defer wStale.DecActiveWithOutcome(0, OutcomeCancelled)

	// Advance past TTL: sweep marks wStale Dead (keeps it registered, active slot intact)
	// and does NOT mark draining worker Dead.
	now = now.Add(31 * time.Second)
	reg.pingAllWorkers(context.Background())

	if wStale.Breaker.State() != StateDead {
		t.Fatalf("expected stale worker marked Dead, got %s", wStale.Breaker.State())
	}
	if _, ok := reg.GetWorker("Worker-Stale"); !ok {
		t.Fatal("expected stale worker NOT unregistered on TTL expiry")
	}
	if wStale.Snapshot().ActiveRequests != 1 {
		t.Fatal("expected TTL not to interrupt active requests")
	}
	if wDrain.Breaker.State() != StateHealthy || !wDrain.IsDraining() {
		t.Fatalf("expected draining worker skipped by TTL, got state=%s draining=%v",
			wDrain.Breaker.State(), wDrain.IsDraining())
	}

	// After half-open cooldown elapses, next sweep probes wStale and restores Healthy.
	now = now.Add(10 * time.Second)
	reg.pingAllWorkers(context.Background())
	if wStale.Breaker.State() != StateHealthy {
		t.Fatalf("expected stale worker recovered via half-open probe, got %s", wStale.Breaker.State())
	}
}

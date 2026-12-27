package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"omniserve/internal/cluster"
	"omniserve/internal/router"
	"omniserve/internal/scheduler"
	"omniserve/internal/telemetry"
)

type nonFlushingRecorder struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func (n *nonFlushingRecorder) Header() http.Header {
	if n.header == nil {
		n.header = make(http.Header)
	}
	return n.header
}

func (n *nonFlushingRecorder) Write(p []byte) (int, error) {
	if n.code == 0 {
		n.code = http.StatusOK
	}
	return n.body.Write(p)
}

func (n *nonFlushingRecorder) WriteHeader(statusCode int) {
	n.code = statusCode
}

type countingFlushRecorder struct {
	*httptest.ResponseRecorder
	writeHeaderCalls int
}

func (c *countingFlushRecorder) WriteHeader(code int) {
	c.writeHeaderCalls++
	c.ResponseRecorder.WriteHeader(code)
}

func (c *countingFlushRecorder) Flush() {
	c.ResponseRecorder.Flush()
}

type failingFlushRecorder struct {
	header           http.Header
	code             int
	writeHeaderCalls int
	writeErr         error
}

func (f *failingFlushRecorder) Header() http.Header {
	if f.header == nil {
		f.header = make(http.Header)
	}
	return f.header
}

func (f *failingFlushRecorder) WriteHeader(code int) {
	f.writeHeaderCalls++
	f.code = code
}

func (f *failingFlushRecorder) Write(_ []byte) (int, error) {
	return 0, f.writeErr
}

func (f *failingFlushRecorder) Flush() {}

func waitDone(t *testing.T, done <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal(msg)
	}
}

func newTestProxy(queueCap int) (*ProxyHandler, *scheduler.BoundedQueue, *telemetry.MetricsCollector) {
	metrics := telemetry.NewMetricsCollector()
	q := scheduler.NewBoundedQueue(queueCap, metrics)
	h := NewProxyHandler(q, nil, metrics, nil)
	return h, q, metrics
}

func makeChatRequest(t *testing.T, ctx context.Context, stream bool) *http.Request {
	t.Helper()
	payload, err := json.Marshal(ChatCompletionRequest{
		Model:    "test-model",
		Messages: []scheduler.ChatMessage{{Role: "user", Content: "hi"}},
		Stream:   stream,
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(payload))
	return req.WithContext(ctx)
}

func popRequest(t *testing.T, q *scheduler.BoundedQueue) *scheduler.Request {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	req, err := q.Pop(ctx)
	if err != nil {
		t.Fatalf("expected enqueued request, got err=%v", err)
	}
	return req
}

func TestHandleChatCompletionsQueueFullReturns429(t *testing.T) {
	h, q, metrics := newTestProxy(1)
	if err := q.Push(&scheduler.Request{ID: "blocker", ResponseChan: make(chan scheduler.StreamChunk, 1)}); err != nil {
		t.Fatalf("push blocker: %v", err)
	}

	rr := httptest.NewRecorder()
	h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), false))

	if rr.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 Too Many Requests, got %d body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "queue_capacity_exceeded") {
		t.Fatalf("expected queue_capacity_exceeded error body, got %s", rr.Body.String())
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0, got %d", snap.ActiveRequests)
	}
}

func TestHandleChatCompletionsQueueClosedReturns503(t *testing.T) {
	h, q, metrics := newTestProxy(4)
	q.Close()

	rr := httptest.NewRecorder()
	h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), false))

	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable, got %d body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "queue_closed") {
		t.Fatalf("expected queue_closed error body, got %s", rr.Body.String())
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0, got %d", snap.ActiveRequests)
	}
}

func TestHandleChatCompletionsNonStreamingSuccess(t *testing.T) {
	h, q, metrics := newTestProxy(4)
	rr := httptest.NewRecorder()
	done := make(chan struct{})

	go func() {
		defer close(done)
		h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), false))
	}()

	req := popRequest(t, q)
	req.ResponseChan <- scheduler.StreamChunk{ID: req.ID, Content: "hello ", WorkerID: "Worker-1", TotalTokens: 2}
	req.ResponseChan <- scheduler.StreamChunk{ID: req.ID, Content: "world", IsLast: true, WorkerID: "Worker-1", TotalTokens: 2}
	req.CloseResponse()
	metrics.DecActiveRequests(true)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handler did not return after final chunk")
	}

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d body=%s", rr.Code, rr.Body.String())
	}
	var resp ChatCompletionResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v body=%s", err, rr.Body.String())
	}
	if len(resp.Choices) != 1 || resp.Choices[0].Message.Content != "hello world" {
		t.Fatalf("expected final chunk content preserved ('hello world'), got %+v", resp.Choices)
	}
	if resp.Choices[0].FinishReason != "stop" {
		t.Fatalf("expected finish_reason=stop, got %s", resp.Choices[0].FinishReason)
	}
	if req.Context.Err() == nil {
		t.Fatal("expected deferred cancel() to cancel req.Context on return")
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 {
		t.Fatalf("expected active=0 ok=1, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestHandleChatCompletionsNonStreamingUpstreamError(t *testing.T) {
	h, q, metrics := newTestProxy(4)
	rr := httptest.NewRecorder()
	done := make(chan struct{})

	go func() {
		defer close(done)
		h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), false))
	}()

	req := popRequest(t, q)
	req.CompleteWithError(errors.New("backend failure"))
	metrics.DecActiveRequests(false)

	waitDone(t, done, "non-streaming handler did not return on upstream error")
	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 Internal Server Error, got %d body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "backend failure") {
		t.Fatalf("expected backend failure message, got %s", rr.Body.String())
	}
	if req.Context.Err() == nil {
		t.Fatal("expected req.Context cancelled on error return")
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
		t.Fatalf("expected active=0 ok=0, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestHandleChatCompletionsNonStreamingIncompleteStreamReturns502(t *testing.T) {
	h, q, metrics := newTestProxy(4)
	rr := httptest.NewRecorder()
	done := make(chan struct{})

	go func() {
		defer close(done)
		h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), false))
	}()

	req := popRequest(t, q)
	req.ResponseChan <- scheduler.StreamChunk{ID: req.ID, Content: "partial"}
	// Close without sending IsLast or Err.
	req.CloseResponse()
	metrics.DecActiveRequests(false)

	waitDone(t, done, "non-streaming handler did not return on incomplete stream")
	if rr.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 Bad Gateway on incomplete stream, got %d body=%s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "incomplete_stream") {
		t.Fatalf("expected incomplete_stream code, got %s", rr.Body.String())
	}
	if req.Context.Err() == nil {
		t.Fatal("expected req.Context cancelled on incomplete stream return")
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
		t.Fatalf("expected active=0 ok=0, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestHandleChatCompletionsNonStreamingClientDisconnect(t *testing.T) {
	h, q, metrics := newTestProxy(4)
	clientCtx, cancelClient := context.WithCancel(context.Background())
	rr := httptest.NewRecorder()
	done := make(chan struct{})

	go func() {
		defer close(done)
		h.HandleChatCompletions(rr, makeChatRequest(t, clientCtx, false))
	}()

	req := popRequest(t, q)
	cancelClient()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("non-streaming handler did not return promptly on client disconnect")
	}
	if req.Context.Err() == nil {
		t.Fatal("expected req.Context cancelled on client disconnect")
	}

	// Simulate ExecuteRequest finishing after seeing cancellation: exactly one decrement.
	metrics.DecActiveRequests(false)
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0 (no double decrement), got %d", snap.ActiveRequests)
	}
}

func TestHandleChatCompletionsStreamingSuccess(t *testing.T) {
	h, q, metrics := newTestProxy(4)
	rr := &countingFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	done := make(chan struct{})

	go func() {
		defer close(done)
		h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), true))
	}()

	req := popRequest(t, q)
	req.ResponseChan <- scheduler.StreamChunk{ID: req.ID, Content: "hello ", WorkerID: "Worker-1"}
	req.ResponseChan <- scheduler.StreamChunk{ID: req.ID, Content: "world", IsLast: true, WorkerID: "Worker-1"}
	req.CloseResponse()
	metrics.DecActiveRequests(true)

	waitDone(t, done, "streaming handler did not return on success")
	if rr.writeHeaderCalls != 1 {
		t.Fatalf("expected WriteHeader called once, got %d", rr.writeHeaderCalls)
	}
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rr.Code)
	}
	body := rr.Body.String()
	if !strings.Contains(body, `"content":"hello "`) || !strings.Contains(body, `"content":"world"`) {
		t.Fatalf("expected both chunks including final chunk content in SSE body, got %s", body)
	}
	if !strings.Contains(body, "data: [DONE]\n\n") {
		t.Fatalf("expected [DONE] terminator, got %s", body)
	}
	if req.Context.Err() == nil {
		t.Fatal("expected req.Context cancelled on streaming completion")
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 1 {
		t.Fatalf("expected active=0 ok=1, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestHandleChatCompletionsStreamingUpstreamError(t *testing.T) {
	h, q, metrics := newTestProxy(4)
	rr := &countingFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	done := make(chan struct{})

	go func() {
		defer close(done)
		h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), true))
	}()

	req := popRequest(t, q)
	req.CompleteWithError(errors.New("stream boom"))
	metrics.DecActiveRequests(false)

	waitDone(t, done, "streaming handler did not return on upstream error")
	if rr.writeHeaderCalls != 1 {
		t.Fatalf("expected exactly one WriteHeader call after SSE headers committed, got %d", rr.writeHeaderCalls)
	}
	body := rr.Body.String()
	if !strings.Contains(body, "stream boom") {
		t.Fatalf("expected SSE error event containing 'stream boom', got %s", body)
	}
	if strings.Contains(body, "[DONE]") {
		t.Fatalf("did not expect [DONE] after upstream error, got %s", body)
	}
	if req.Context.Err() == nil {
		t.Fatal("expected req.Context cancelled after SSE error")
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 || snap.SuccessfulRequests != 0 {
		t.Fatalf("expected active=0 ok=0, got active=%d ok=%d", snap.ActiveRequests, snap.SuccessfulRequests)
	}
}

func TestHandleChatCompletionsStreamingIncompleteStream(t *testing.T) {
	h, q, metrics := newTestProxy(4)
	rr := &countingFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	done := make(chan struct{})

	go func() {
		defer close(done)
		h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), true))
	}()

	req := popRequest(t, q)
	req.ResponseChan <- scheduler.StreamChunk{ID: req.ID, Content: "partial"}
	req.CloseResponse()
	metrics.DecActiveRequests(false)

	waitDone(t, done, "streaming handler did not return on incomplete stream")
	if rr.writeHeaderCalls != 1 {
		t.Fatalf("expected exactly one WriteHeader call after SSE headers committed, got %d", rr.writeHeaderCalls)
	}
	body := rr.Body.String()
	if !strings.Contains(body, `"code":"incomplete_stream"`) {
		t.Fatalf("expected incomplete_stream SSE error event, got %s", body)
	}
	if strings.Contains(body, "[DONE]") {
		t.Fatalf("did not expect [DONE] after incomplete stream, got %s", body)
	}
	if req.Context.Err() == nil {
		t.Fatal("expected req.Context cancelled after incomplete stream")
	}
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0, got %d", snap.ActiveRequests)
	}
}

func TestStreamSSEResponseIncompleteReturnsError(t *testing.T) {
	rr := &countingFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	ch := make(chan scheduler.StreamChunk)
	close(ch)

	httpReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	err := StreamSSEResponse(rr, httpReq, &scheduler.Request{ID: "empty", ResponseChan: ch}, "test-model")
	if !errors.Is(err, ErrIncompleteStream) {
		t.Fatalf("expected ErrIncompleteStream, got %v", err)
	}
	if rr.writeHeaderCalls != 1 {
		t.Fatalf("expected single WriteHeader call, got %d", rr.writeHeaderCalls)
	}
	if strings.Contains(rr.Body.String(), "[DONE]") {
		t.Fatalf("did not expect [DONE] on empty close, got %s", rr.Body.String())
	}
}

func TestStreamSSEResponseNilGuard(t *testing.T) {
	rr := httptest.NewRecorder()
	httpReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	if err := StreamSSEResponse(rr, httpReq, nil, "test-model"); err == nil {
		t.Fatal("expected error for nil Request")
	}
	if rr.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 for nil Request, got %d", rr.Code)
	}

	rr2 := httptest.NewRecorder()
	cancelled := false
	req := &scheduler.Request{
		ID:         "nil-chan",
		CancelFunc: func() { cancelled = true },
	}
	if err := StreamSSEResponse(rr2, httpReq, req, "test-model"); err == nil {
		t.Fatal("expected error for nil ResponseChan")
	}
	if !cancelled {
		t.Fatal("expected CancelFunc called for nil ResponseChan")
	}
	if rr2.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 for nil ResponseChan, got %d", rr2.Code)
	}
}

func TestHandleChatCompletionsStreamingClientDisconnect(t *testing.T) {
	h, q, metrics := newTestProxy(4)
	clientCtx, cancelClient := context.WithCancel(context.Background())
	rr := &countingFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	done := make(chan struct{})

	go func() {
		defer close(done)
		h.HandleChatCompletions(rr, makeChatRequest(t, clientCtx, true))
	}()

	req := popRequest(t, q)
	cancelClient()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("streaming handler did not return promptly on client disconnect")
	}
	if req.Context.Err() == nil {
		t.Fatal("expected req.Context cancelled on client disconnect")
	}

	metrics.DecActiveRequests(false)
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0 (no double decrement), got %d", snap.ActiveRequests)
	}
}

func TestHandleChatCompletionsStreamingUnsupportedFlusher(t *testing.T) {
	h, q, metrics := newTestProxy(4)
	nf := &nonFlushingRecorder{}
	done := make(chan struct{})

	go func() {
		defer close(done)
		h.HandleChatCompletions(nf, makeChatRequest(t, context.Background(), true))
	}()

	req := popRequest(t, q)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handler did not return for non-flushing writer")
	}
	if nf.code != http.StatusInternalServerError {
		t.Fatalf("expected 500 for non-flushing writer, got %d", nf.code)
	}
	if req.Context.Err() == nil {
		t.Fatal("expected req.Context cancelled for non-flushing writer")
	}

	// Simulate ExecuteRequest finishing once after cancellation.
	metrics.DecActiveRequests(false)
	if snap := metrics.Snapshot(); snap.ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0 (no double decrement), got %d", snap.ActiveRequests)
	}
}

func TestStreamSSEResponseIncompleteWriteErrorCancels(t *testing.T) {
	writeErr := errors.New("broken pipe")
	fw := &failingFlushRecorder{writeErr: writeErr}
	ch := make(chan scheduler.StreamChunk)
	close(ch)

	cancelled := false
	req := &scheduler.Request{
		ID:           "incomplete-write-err",
		ResponseChan: ch,
		CancelFunc:   func() { cancelled = true },
	}
	httpReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	err := StreamSSEResponse(fw, httpReq, req, "test-model")
	if !errors.Is(err, writeErr) {
		t.Fatalf("expected write error %v, got %v", writeErr, err)
	}
	if !cancelled {
		t.Fatal("expected CancelFunc called when incomplete-stream error event write fails")
	}
	if fw.writeHeaderCalls != 1 {
		t.Fatalf("expected single WriteHeader call, got %d", fw.writeHeaderCalls)
	}
}

func TestStreamSSEResponseUpstreamErrorWriteErrorCancels(t *testing.T) {
	writeErr := errors.New("connection reset")
	fw := &failingFlushRecorder{writeErr: writeErr}
	ch := make(chan scheduler.StreamChunk, 1)
	ch <- scheduler.StreamChunk{ID: "err-write-fail", Err: errors.New("upstream boom"), IsLast: true}
	close(ch)

	cancelled := false
	req := &scheduler.Request{
		ID:           "err-write-fail",
		ResponseChan: ch,
		CancelFunc:   func() { cancelled = true },
	}
	httpReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	err := StreamSSEResponse(fw, httpReq, req, "test-model")
	if !errors.Is(err, writeErr) {
		t.Fatalf("expected write error %v, got %v", writeErr, err)
	}
	if !cancelled {
		t.Fatal("expected CancelFunc called when upstream error event write fails")
	}
	if fw.writeHeaderCalls != 1 {
		t.Fatalf("expected single WriteHeader call, got %d", fw.writeHeaderCalls)
	}
}

func TestHandleChatCompletionsPropagatesModelAndRawPrompt(t *testing.T) {
	h, q, metrics := newTestProxy(4)
	longPrompt := strings.Repeat("p", 350)
	payload, _ := json.Marshal(ChatCompletionRequest{
		Model:  "custom-model",
		Prompt: longPrompt,
		Stream: false,
	})

	rr := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.HandleChatCompletions(rr, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(payload)))
	}()

	req := popRequest(t, q)
	if req.Model != "custom-model" {
		t.Fatalf("expected req.Model=custom-model, got %q", req.Model)
	}
	if req.RawPrompt != longPrompt {
		t.Fatalf("expected full RawPrompt len=%d, got len=%d", len(longPrompt), len(req.RawPrompt))
	}
	req.ResponseChan <- scheduler.StreamChunk{ID: req.ID, Content: "ok", IsLast: true}
	req.CloseResponse()
	metrics.DecActiveRequests(true)

	waitDone(t, done, "handler did not finish")
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d body=%s", rr.Code, rr.Body.String())
	}
}

func TestHandleChatCompletionsNonStreamingPropagatesUpstreamStatus(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		wantCode int
	}{
		{"400", &cluster.UpstreamError{StatusCode: http.StatusBadRequest, Message: "bad input"}, http.StatusBadRequest},
		{"429", &cluster.UpstreamError{StatusCode: http.StatusTooManyRequests, Message: "slow down"}, http.StatusTooManyRequests},
		{"503", &cluster.UpstreamError{StatusCode: http.StatusServiceUnavailable, Message: "down"}, http.StatusServiceUnavailable},
		{"generic", errors.New("boom"), http.StatusInternalServerError},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, q, metrics := newTestProxy(4)
			rr := httptest.NewRecorder()
			done := make(chan struct{})

			go func() {
				defer close(done)
				h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), false))
			}()

			req := popRequest(t, q)
			req.CompleteWithError(tc.err)
			metrics.DecActiveRequests(false)

			waitDone(t, done, "handler did not return on error")
			if rr.Code != tc.wantCode {
				t.Fatalf("expected HTTP %d, got %d body=%s", tc.wantCode, rr.Code, rr.Body.String())
			}
		})
	}
}

func TestProxyEndToEndRealWorkerSSESuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		for _, ev := range []string{
			"data: {\"choices\":[{\"delta\":{\"content\":\"real \"}}]}\n\n",
			"data: {\"choices\":[{\"delta\":{\"content\":\"stream\"}}]}\n\n",
			"data: [DONE]\n\n",
		} {
			_, _ = io.WriteString(w, ev)
			flusher.Flush()
		}
	}))
	defer srv.Close()

	metrics := telemetry.NewMetricsCollector()
	reg := cluster.NewClusterRegistry(router.NewHashRing(16), metrics)
	worker := cluster.NewWorkerNode("Worker-1", srv.URL, 16, false)
	reg.RegisterWorker(worker)

	q := scheduler.NewBoundedQueue(8, metrics)
	batcher := scheduler.NewDynamicBatcher(q, scheduler.BatchConfig{MaxBatchSize: 4, BatchTimeout: 5 * time.Millisecond}, reg.ExecuteBatch, metrics)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	batcher.Start(ctx)

	h := NewProxyHandler(q, reg, metrics, batcher)
	rr := &countingFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), true))
	batcher.Stop()

	if rr.writeHeaderCalls != 1 || rr.Code != http.StatusOK {
		t.Fatalf("expected single 200 header, got calls=%d code=%d", rr.writeHeaderCalls, rr.Code)
	}
	body := rr.Body.String()
	idx1 := strings.Index(body, `"content":"real "`)
	idx2 := strings.Index(body, `"content":"stream"`)
	idxStop := strings.Index(body, `"finish_reason":"stop"`)
	idxDone := strings.Index(body, "data: [DONE]\n\n")
	if idx1 < 0 || idx2 <= idx1 || idxStop <= idx2 || idxDone <= idxStop {
		t.Fatalf("unexpected SSE chunk ordering: %s", body)
	}
	if strings.Count(body, "data: [DONE]") != 1 {
		t.Fatalf("expected exactly one [DONE] terminator, got %s", body)
	}
	if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
		t.Fatal("expected active counters balanced to 0")
	}
}

func TestProxyEndToEndRealWorkerSSEIncompleteNoDone(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
		flusher.Flush()
		// Close without [DONE].
	}))
	defer srv.Close()

	metrics := telemetry.NewMetricsCollector()
	reg := cluster.NewClusterRegistry(router.NewHashRing(16), metrics)
	worker := cluster.NewWorkerNode("Worker-1", srv.URL, 16, false)
	reg.RegisterWorker(worker)

	q := scheduler.NewBoundedQueue(8, metrics)
	batcher := scheduler.NewDynamicBatcher(q, scheduler.BatchConfig{MaxBatchSize: 4, BatchTimeout: 5 * time.Millisecond}, reg.ExecuteBatch, metrics)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	batcher.Start(ctx)

	h := NewProxyHandler(q, reg, metrics, batcher)
	rr := &countingFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
	h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), true))
	batcher.Stop()

	body := rr.Body.String()
	if !strings.Contains(body, `"content":"partial"`) {
		t.Fatalf("expected partial content forwarded before error, got %s", body)
	}
	if !strings.Contains(body, `"error":`) || strings.Contains(body, "data: [DONE]") {
		t.Fatalf("expected SSE error event without data: [DONE], got %s", body)
	}
	if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
		t.Fatal("expected active counters balanced to 0")
	}
	if !worker.Breaker.IsAvailable() || worker.Snapshot().TotalRequests != 1 {
		t.Fatalf("unexpected worker snapshot: %+v", worker.Snapshot())
	}
}

func TestHandleChatCompletionsPreEnqueueCancelledAndExpired(t *testing.T) {
	h, q, metrics := newTestProxy(4)

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	rr1 := httptest.NewRecorder()
	h.HandleChatCompletions(rr1, makeChatRequest(t, cancelledCtx, false))
	if q.Len() != 0 || metrics.Snapshot().ActiveRequests != 0 {
		t.Fatalf("expected cancelled request not enqueued and active=0, got len=%d active=%d",
			q.Len(), metrics.Snapshot().ActiveRequests)
	}

	expiredCtx, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	rr2 := httptest.NewRecorder()
	h.HandleChatCompletions(rr2, makeChatRequest(t, expiredCtx, false))
	if q.Len() != 0 || metrics.Snapshot().ActiveRequests != 0 {
		t.Fatalf("expected expired request not enqueued and active=0, got len=%d active=%d",
			q.Len(), metrics.Snapshot().ActiveRequests)
	}
}

func TestHandleChatCompletionsSetRequestTimeoutIgnoresNonPositive(t *testing.T) {
	h, _, _ := newTestProxy(4)
	if got := time.Duration(h.requestTimeout.Load()); got != 0 {
		t.Fatalf("expected default timeout 0, got %v", got)
	}
	h.SetRequestTimeout(250 * time.Millisecond)
	h.SetRequestTimeout(0)
	h.SetRequestTimeout(-10 * time.Millisecond)
	if got := time.Duration(h.requestTimeout.Load()); got != 250*time.Millisecond {
		t.Fatalf("expected valid timeout 250ms preserved, got %v", got)
	}
}

func TestHandleChatCompletionsTimeoutDistinction(t *testing.T) {
	newSlowServer := func(t *testing.T) (*httptest.Server, chan struct{}) {
		t.Helper()
		cancelled := make(chan struct{}, 4)
		abort := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Drain request body so net/http starts background EOF detection for client disconnects.
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case <-r.Context().Done():
				cancelled <- struct{}{}
			case <-abort:
			}
		}))
		t.Cleanup(func() {
			close(abort)
			srv.Close()
		})
		return srv, cancelled
	}

	t.Run("gateway timeout returns 504 without tripping breaker", func(t *testing.T) {
		srv, upstreamCancelled := newSlowServer(t)
		metrics := telemetry.NewMetricsCollector()
		reg := cluster.NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.SetInferenceTimeout(5 * time.Second)
		worker := cluster.NewWorkerNode("Worker-1", srv.URL, 16, false)
		reg.RegisterWorker(worker)

		q := scheduler.NewBoundedQueue(8, metrics)
		batcher := scheduler.NewDynamicBatcher(q, scheduler.BatchConfig{MaxBatchSize: 1, BatchTimeout: 5 * time.Millisecond}, reg.ExecuteBatch, metrics)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		batcher.Start(ctx)

		h := NewProxyHandler(q, reg, metrics, batcher)
		h.SetRequestTimeout(60 * time.Millisecond)

		rr := httptest.NewRecorder()
		h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), false))
		batcher.Stop()

		select {
		case <-upstreamCancelled:
		case <-time.After(time.Second):
			t.Fatal("upstream request was not cancelled on gateway timeout")
		}
		if rr.Code != http.StatusGatewayTimeout || !strings.Contains(rr.Body.String(), "gateway_timeout") {
			t.Fatalf("expected 504 gateway_timeout, got code=%d body=%s", rr.Code, rr.Body.String())
		}
		if worker.Breaker.State() != cluster.StateHealthy {
			t.Fatalf("expected healthy breaker after gateway timeout, got %s", worker.Breaker.State())
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})

	t.Run("caller deadline does not write 504 or trip breaker", func(t *testing.T) {
		srv, upstreamCancelled := newSlowServer(t)
		metrics := telemetry.NewMetricsCollector()
		reg := cluster.NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.SetInferenceTimeout(5 * time.Second)
		worker := cluster.NewWorkerNode("Worker-1", srv.URL, 16, false)
		reg.RegisterWorker(worker)

		q := scheduler.NewBoundedQueue(8, metrics)
		batcher := scheduler.NewDynamicBatcher(q, scheduler.BatchConfig{MaxBatchSize: 1, BatchTimeout: 5 * time.Millisecond}, reg.ExecuteBatch, metrics)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		batcher.Start(ctx)

		h := NewProxyHandler(q, reg, metrics, batcher)
		h.SetRequestTimeout(5 * time.Second)

		callerCtx, cancelCaller := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer cancelCaller()
		rr := httptest.NewRecorder()
		h.HandleChatCompletions(rr, makeChatRequest(t, callerCtx, false))
		batcher.Stop()

		select {
		case <-upstreamCancelled:
		case <-time.After(time.Second):
			t.Fatal("upstream request was not cancelled on caller deadline")
		}
		if rr.Body.Len() != 0 {
			t.Fatalf("expected no response written to expired caller context, got code=%d body=%s", rr.Code, rr.Body.String())
		}
		if worker.Breaker.State() != cluster.StateHealthy {
			t.Fatalf("expected healthy breaker after caller deadline, got %s", worker.Breaker.State())
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})

	t.Run("registry inference timeout returns 500 and records breaker failure", func(t *testing.T) {
		srv, upstreamCancelled := newSlowServer(t)
		metrics := telemetry.NewMetricsCollector()
		reg := cluster.NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.SetInferenceTimeout(60 * time.Millisecond)
		worker := cluster.NewWorkerNode("Worker-1", srv.URL, 16, false)
		reg.RegisterWorker(worker)

		q := scheduler.NewBoundedQueue(8, metrics)
		batcher := scheduler.NewDynamicBatcher(q, scheduler.BatchConfig{MaxBatchSize: 1, BatchTimeout: 5 * time.Millisecond}, reg.ExecuteBatch, metrics)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		batcher.Start(ctx)

		h := NewProxyHandler(q, reg, metrics, batcher)
		h.SetRequestTimeout(5 * time.Second)

		rr := httptest.NewRecorder()
		h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), false))
		batcher.Stop()

		select {
		case <-upstreamCancelled:
		case <-time.After(time.Second):
			t.Fatal("upstream request was not cancelled on registry inference timeout")
		}
		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500 on registry inference timeout, got code=%d body=%s", rr.Code, rr.Body.String())
		}
		// One failure won't trip threshold=5; verify via a second timeout that it reaches Degraded (2 failures).
		rr2 := httptest.NewRecorder()
		batcher2 := scheduler.NewDynamicBatcher(q, scheduler.BatchConfig{MaxBatchSize: 1, BatchTimeout: 5 * time.Millisecond}, reg.ExecuteBatch, metrics)
		batcher2.Start(ctx)
		h.HandleChatCompletions(rr2, makeChatRequest(t, context.Background(), false))
		batcher2.Stop()
		if worker.Breaker.State() != cluster.StateDegraded {
			t.Fatalf("expected breaker StateDegraded after 2 registry timeouts, got %s", worker.Breaker.State())
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})

	t.Run("streaming gateway timeout emits SSE error without data: [DONE]", func(t *testing.T) {
		srv, upstreamCancelled := newSlowServer(t)
		metrics := telemetry.NewMetricsCollector()
		reg := cluster.NewClusterRegistry(router.NewHashRing(16), metrics)
		reg.SetInferenceTimeout(5 * time.Second)
		worker := cluster.NewWorkerNode("Worker-1", srv.URL, 16, false)
		reg.RegisterWorker(worker)

		q := scheduler.NewBoundedQueue(8, metrics)
		batcher := scheduler.NewDynamicBatcher(q, scheduler.BatchConfig{MaxBatchSize: 1, BatchTimeout: 5 * time.Millisecond}, reg.ExecuteBatch, metrics)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		batcher.Start(ctx)

		h := NewProxyHandler(q, reg, metrics, batcher)
		h.SetRequestTimeout(60 * time.Millisecond)

		rr := &countingFlushRecorder{ResponseRecorder: httptest.NewRecorder()}
		h.HandleChatCompletions(rr, makeChatRequest(t, context.Background(), true))
		batcher.Stop()

		select {
		case <-upstreamCancelled:
		case <-time.After(time.Second):
			t.Fatal("upstream request was not cancelled on streaming gateway timeout")
		}
		if rr.writeHeaderCalls != 1 || rr.Code != http.StatusOK {
			t.Fatalf("expected single 200 SSE header, got calls=%d code=%d", rr.writeHeaderCalls, rr.Code)
		}
		body := rr.Body.String()
		if !strings.Contains(body, `"error":`) || strings.Contains(body, "data: [DONE]") {
			t.Fatalf("expected SSE error event without data: [DONE], got %s", body)
		}
		if worker.Breaker.State() != cluster.StateHealthy {
			t.Fatalf("expected healthy breaker after streaming gateway timeout, got %s", worker.Breaker.State())
		}
		if metrics.Snapshot().ActiveRequests != 0 || worker.Snapshot().ActiveRequests != 0 {
			t.Fatal("expected active counters balanced to 0")
		}
	})
}

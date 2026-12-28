package test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"omniserve/internal/cluster"
	"omniserve/internal/proxy"
	"omniserve/internal/router"
	"omniserve/internal/scheduler"
	"omniserve/internal/telemetry"
)

type gwOptions struct {
	queueCap           int
	maxBatchSize       int
	batchTimeout       time.Duration
	maxInFlightBatches int
	workerMaxConc      int64
	retryPolicy        *cluster.RetryPolicy
	requestTimeout     time.Duration
	inferenceTimeout   time.Duration
	maxInFlightReqs    int
	maxBodyBytes       int64
}

func defaultGWOptions() gwOptions {
	return gwOptions{
		queueCap:           32,
		maxBatchSize:       1,
		batchTimeout:       5 * time.Millisecond,
		maxInFlightBatches: 4,
		workerMaxConc:      32,
	}
}

type integrationGateway struct {
	server     *httptest.Server
	client     *http.Client
	metrics    *telemetry.MetricsCollector
	ring       *router.HashRing
	registry   *cluster.ClusterRegistry
	queue      *scheduler.BoundedQueue
	batcher    *scheduler.DynamicBatcher
	handler    *proxy.ProxyHandler
	workers    []*cluster.WorkerNode
	upstreams  []*httptest.Server
	rootCancel context.CancelFunc
	abortCh    chan struct{}
	abortOnce  sync.Once
}

func (g *integrationGateway) abort() {
	g.abortOnce.Do(func() { close(g.abortCh) })
}

func newIntegrationGateway(t *testing.T, handlers []http.HandlerFunc, opts gwOptions) *integrationGateway {
	t.Helper()

	if opts.queueCap <= 0 {
		opts.queueCap = 32
	}
	if opts.maxBatchSize <= 0 {
		opts.maxBatchSize = 1
	}
	if opts.batchTimeout <= 0 {
		opts.batchTimeout = 5 * time.Millisecond
	}
	if opts.maxInFlightBatches <= 0 {
		opts.maxInFlightBatches = 4
	}
	if opts.workerMaxConc <= 0 {
		opts.workerMaxConc = 32
	}

	rootCtx, rootCancel := context.WithCancel(context.Background())
	metrics := telemetry.NewMetricsCollector()
	ring := router.NewHashRing(64)
	reg := cluster.NewClusterRegistry(ring, metrics)
	if opts.retryPolicy != nil {
		reg.SetRetryPolicy(*opts.retryPolicy)
	}
	if opts.inferenceTimeout > 0 {
		reg.SetInferenceTimeout(opts.inferenceTimeout)
	}

	abortCh := make(chan struct{})
	upstreams := make([]*httptest.Server, 0, len(handlers))
	workers := make([]*cluster.WorkerNode, 0, len(handlers))
	for i, fn := range handlers {
		srv := httptest.NewServer(fn)
		upstreams = append(upstreams, srv)
		w := cluster.NewWorkerNode(fmt.Sprintf("Worker-%d", i+1), srv.URL, opts.workerMaxConc, false)
		reg.RegisterWorker(w)
		workers = append(workers, w)
	}

	q := scheduler.NewBoundedQueue(opts.queueCap, metrics)
	batcher := scheduler.NewDynamicBatcher(q, scheduler.BatchConfig{
		MaxBatchSize:       opts.maxBatchSize,
		BatchTimeout:       opts.batchTimeout,
		MaxInFlightBatches: opts.maxInFlightBatches,
	}, reg.ExecuteBatch, metrics)
	batcher.Start(rootCtx)

	h := proxy.NewProxyHandler(q, reg, metrics, batcher)
	if opts.requestTimeout > 0 {
		h.SetRequestTimeout(opts.requestTimeout)
	}
	if opts.maxInFlightReqs > 0 {
		h.SetMaxInFlightRequests(opts.maxInFlightReqs)
	}
	if opts.maxBodyBytes > 0 {
		h.SetMaxRequestBodyBytes(opts.maxBodyBytes)
	}

	mux := http.NewServeMux()
	h.RegisterRoutes(mux)
	gwSrv := httptest.NewServer(proxy.WithCORS(mux))

	gw := &integrationGateway{
		server:     gwSrv,
		client:     &http.Client{Timeout: 5 * time.Second},
		metrics:    metrics,
		ring:       ring,
		registry:   reg,
		queue:      q,
		batcher:    batcher,
		handler:    h,
		workers:    workers,
		upstreams:  upstreams,
		rootCancel: rootCancel,
		abortCh:    abortCh,
	}

	t.Cleanup(func() {
		gw.abort()
		gwSrv.Close()
		q.Close()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutCancel()
		_ = batcher.Shutdown(shutCtx)
		reg.Stop()
		rootCancel()
		for _, srv := range upstreams {
			srv.Close()
		}
	})

	return gw
}

func jsonCompletionHandler(content string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    "up-1",
			"model": "test-model",
			"choices": []map[string]any{
				{
					"index":   0,
					"message": map[string]string{"role": "assistant", "content": content},
				},
			},
			"usage": map[string]int{"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5},
		})
	}
}

func sseCompletionHandler(chunks []string, includeDone bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		for _, c := range chunks {
			payload, _ := json.Marshal(map[string]any{
				"choices": []map[string]any{
					{"delta": map[string]string{"content": c}},
				},
			})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", payload)
			flusher.Flush()
		}
		if includeDone {
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
			flusher.Flush()
		}
	}
}

type httpResult struct {
	resp *http.Response
	err  error
}

func doPostChat(gw *integrationGateway, ctx context.Context, body string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, gw.server.URL+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := gw.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("POST /v1/chat/completions failed: %w", err)
	}
	return resp, nil
}

func postChat(t *testing.T, gw *integrationGateway, ctx context.Context, body string) *http.Response {
	t.Helper()
	resp, err := doPostChat(gw, ctx, body)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func waitWG(t *testing.T, wg *sync.WaitGroup, timeout time.Duration, msg string) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		wg.Wait()
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatalf("timed out: %s", msg)
	}
}

func readBodyString(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return string(data)
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		if cond() {
			return
		}
		select {
		case <-timer.C:
			t.Fatalf("timed out: %s", msg)
		case <-ticker.C:
		}
	}
}

func assertBalanced(t *testing.T, gw *integrationGateway) {
	t.Helper()
	waitUntil(t, 2*time.Second, func() bool {
		if gw.metrics.Snapshot().ActiveRequests != 0 || gw.queue.Len() != 0 {
			return false
		}
		for _, w := range gw.workers {
			if w.Snapshot().ActiveRequests != 0 {
				return false
			}
		}
		return true
	}, "expected active, queue, and worker counters balanced to 0")
}

func findPromptForWorker(t *testing.T, ring *router.HashRing, targetWorkerID string) string {
	t.Helper()
	for i := 0; i < 10000; i++ {
		prompt := fmt.Sprintf("route-probe-%d", i)
		_, h := router.ExtractAndHash(nil, prompt)
		id, err := ring.GetWorker(h, nil)
		if err == nil && id == targetWorkerID {
			return prompt
		}
	}
	t.Fatalf("could not find prompt routing to %s", targetWorkerID)
	return ""
}

func TestE2E_NonStreamingAndStreamingSuccess(t *testing.T) {
	gw := newIntegrationGateway(t, []http.HandlerFunc{
		func(w http.ResponseWriter, r *http.Request) {
			var payload struct {
				Stream bool `json:"stream"`
			}
			_ = json.NewDecoder(r.Body).Decode(&payload)
			if payload.Stream {
				sseCompletionHandler([]string{"hello", " world"}, true)(w, r)
				return
			}
			jsonCompletionHandler("hello from worker")(w, r)
		},
	}, defaultGWOptions())

	// Non-streaming success.
	resp := postChat(t, gw, context.Background(), `{"model":"e2e-model","messages":[{"role":"user","content":"hi"}]}`)
	raw := readBodyString(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", resp.StatusCode, raw)
	}
	var parsed proxy.ChatCompletionResponse
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		t.Fatalf("unmarshal response: %v (body=%s)", err, raw)
	}
	if parsed.Model != "e2e-model" || len(parsed.Choices) != 1 || parsed.Choices[0].Message.Content != "hello from worker" {
		t.Fatalf("unexpected completion response: %+v", parsed)
	}
	if parsed.SystemFingerprint != "Worker-1" {
		t.Fatalf("expected Worker-1 fingerprint, got %q", parsed.SystemFingerprint)
	}

	// Streaming success.
	sResp := postChat(t, gw, context.Background(), `{"model":"e2e-model","prompt":"hi","stream":true}`)
	sRaw := readBodyString(t, sResp)
	if sResp.StatusCode != http.StatusOK {
		t.Fatalf("expected streaming 200, got %d body=%s", sResp.StatusCode, sRaw)
	}
	if ct := sResp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("expected text/event-stream, got %q", ct)
	}
	if !strings.Contains(sRaw, "hello") || !strings.Contains(sRaw, " world") || !strings.Contains(sRaw, "data: [DONE]") {
		t.Fatalf("expected streamed tokens and data: [DONE], got %s", sRaw)
	}

	// Operational endpoints.
	for _, path := range []string{"/health", "/api/v1/workers", "/api/v1/metrics"} {
		r, err := gw.client.Get(gw.server.URL + path)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		body := readBodyString(t, r)
		if r.StatusCode != http.StatusOK {
			t.Fatalf("GET %s got %d body=%s", path, r.StatusCode, body)
		}
	}

	assertBalanced(t, gw)
	if snap := gw.metrics.Snapshot(); snap.SuccessfulRequests != 2 {
		t.Fatalf("expected SuccessfulRequests=2, got %d", snap.SuccessfulRequests)
	}
}

func TestE2E_StreamingIncompleteAndUpstreamErrors(t *testing.T) {
	t.Run("incomplete upstream SSE emits SSE error without data: [DONE]", func(t *testing.T) {
		gw := newIntegrationGateway(t, []http.HandlerFunc{
			sseCompletionHandler([]string{"partial"}, false),
		}, defaultGWOptions())

		resp := postChat(t, gw, context.Background(), `{"prompt":"hi","stream":true}`)
		body := readBodyString(t, resp)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 SSE commit, got %d body=%s", resp.StatusCode, body)
		}
		if !strings.Contains(body, `"error":`) || strings.Contains(body, "data: [DONE]") {
			t.Fatalf("expected SSE error event without data: [DONE], got %s", body)
		}
		assertBalanced(t, gw)
	})

	t.Run("upstream 400 propagates status without tripping breaker", func(t *testing.T) {
		gw := newIntegrationGateway(t, []http.HandlerFunc{
			func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"message":"bad upstream prompt"}}`))
			},
		}, defaultGWOptions())

		for i := 0; i < 3; i++ {
			resp := postChat(t, gw, context.Background(), `{"prompt":"hi"}`)
			body := readBodyString(t, resp)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d body=%s", resp.StatusCode, body)
			}
		}
		if gw.workers[0].Breaker.State() != cluster.StateHealthy {
			t.Fatalf("expected breaker Healthy after 400s, got %s", gw.workers[0].Breaker.State())
		}
		assertBalanced(t, gw)
	})

	t.Run("upstream 500 propagates status and records breaker failure", func(t *testing.T) {
		gw := newIntegrationGateway(t, []http.HandlerFunc{
			func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":{"message":"boom"}}`))
			},
		}, defaultGWOptions())

		for i := 0; i < 2; i++ {
			resp := postChat(t, gw, context.Background(), `{"prompt":"hi"}`)
			body := readBodyString(t, resp)
			if resp.StatusCode != http.StatusInternalServerError {
				t.Fatalf("expected 500, got %d body=%s", resp.StatusCode, body)
			}
		}
		if gw.workers[0].Breaker.State() != cluster.StateDegraded {
			t.Fatalf("expected breaker Degraded after two 500s, got %s", gw.workers[0].Breaker.State())
		}
		assertBalanced(t, gw)
	})
}

func TestE2E_RetryFailoverAndBudgetUnderFailure(t *testing.T) {
	opts := defaultGWOptions()
	policy := cluster.RetryPolicy{
		MaxAttempts:     2,
		BaseBackoff:     time.Millisecond,
		MaxBackoff:      time.Millisecond,
		MaxRetryRatio:   0,
		MinRetryReserve: 1,
		MaxRetryTokens:  1,
	}
	opts.retryPolicy = &policy

	gw := newIntegrationGateway(t, []http.HandlerFunc{
		func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"message":"overloaded"}}`))
		},
		jsonCompletionHandler("failover-ok"),
	}, opts)

	// Deterministically route both requests to Worker-1 first.
	prompt := findPromptForWorker(t, gw.ring, "Worker-1")
	payload := fmt.Sprintf(`{"prompt":%q}`, prompt)

	// First request consumes the single retry token and succeeds on Worker-2.
	resp1 := postChat(t, gw, context.Background(), payload)
	body1 := readBodyString(t, resp1)
	if resp1.StatusCode != http.StatusOK || !strings.Contains(body1, "failover-ok") {
		t.Fatalf("expected first request failover 200 failover-ok, got %d body=%s", resp1.StatusCode, body1)
	}

	// Second request hits Worker-1 (503) and cannot retry because the budget is exhausted.
	resp2 := postChat(t, gw, context.Background(), payload)
	body2 := readBodyString(t, resp2)
	if resp2.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected second request 503 after budget exhausted, got %d body=%s", resp2.StatusCode, body2)
	}

	if got := gw.workers[0].Snapshot().TotalRequests; got != 2 {
		t.Fatalf("expected Worker-1 TotalRequests=2, got %d", got)
	}
	if got := gw.workers[1].Snapshot().TotalRequests; got != 1 {
		t.Fatalf("expected Worker-2 TotalRequests=1, got %d", got)
	}
	assertBalanced(t, gw)
}

func TestE2E_DeadlineTimeoutAndClientCancellation(t *testing.T) {
	t.Run("gateway timeout returns 504 and cancels upstream without breaker failure", func(t *testing.T) {
		cancelled := make(chan struct{}, 2)
		var gw *integrationGateway
		opts := defaultGWOptions()
		opts.requestTimeout = 80 * time.Millisecond
		opts.inferenceTimeout = 5 * time.Second

		gw = newIntegrationGateway(t, []http.HandlerFunc{
			func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				select {
				case <-r.Context().Done():
					cancelled <- struct{}{}
				case <-gw.abortCh:
				}
			},
		}, opts)

		resp := postChat(t, gw, context.Background(), `{"prompt":"slow"}`)
		body := readBodyString(t, resp)
		if resp.StatusCode != http.StatusGatewayTimeout {
			t.Fatalf("expected 504 gateway timeout, got %d body=%s", resp.StatusCode, body)
		}
		select {
		case <-cancelled:
		case <-time.After(time.Second):
			t.Fatal("upstream request was not cancelled on gateway timeout")
		}
		if gw.workers[0].Breaker.State() != cluster.StateHealthy {
			t.Fatalf("expected breaker Healthy on gateway timeout, got %s", gw.workers[0].Breaker.State())
		}
		assertBalanced(t, gw)
	})

	t.Run("client disconnect cancels upstream without breaker failure", func(t *testing.T) {
		started := make(chan struct{}, 2)
		cancelled := make(chan struct{}, 2)
		var gw *integrationGateway
		opts := defaultGWOptions()
		opts.inferenceTimeout = 5 * time.Second

		gw = newIntegrationGateway(t, []http.HandlerFunc{
			func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				started <- struct{}{}
				select {
				case <-r.Context().Done():
					cancelled <- struct{}{}
				case <-gw.abortCh:
				}
			},
		}, opts)

		clientCtx, cancelClient := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			req, _ := http.NewRequestWithContext(clientCtx, http.MethodPost, gw.server.URL+"/v1/chat/completions", strings.NewReader(`{"prompt":"cancel-me"}`))
			resp, err := gw.client.Do(req)
			if resp != nil {
				_ = resp.Body.Close()
			}
			errCh <- err
		}()

		select {
		case <-started:
		case <-time.After(time.Second):
			cancelClient()
			t.Fatal("upstream never started")
		}

		cancelClient()
		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("client request did not abort promptly")
		}
		select {
		case <-cancelled:
		case <-time.After(time.Second):
			t.Fatal("upstream did not observe client cancellation")
		}
		if gw.workers[0].Breaker.State() != cluster.StateHealthy {
			t.Fatalf("expected breaker Healthy on client disconnect, got %s", gw.workers[0].Breaker.State())
		}
		assertBalanced(t, gw)
	})
}

func TestE2E_OverloadBackpressureAndAdmission(t *testing.T) {
	t.Run("admission limit returns 429 with Retry-After and releases slots", func(t *testing.T) {
		const limit = 2
		const contenders = 8
		entered := make(chan struct{}, contenders)
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(releaseFn)

		opts := defaultGWOptions()
		opts.maxInFlightReqs = limit
		opts.maxInFlightBatches = limit
		opts.workerMaxConc = 16
		opts.queueCap = 16

		gw := newIntegrationGateway(t, []http.HandlerFunc{
			func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				entered <- struct{}{}
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"ok","model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],"usage":{"completion_tokens":1}}`))
			},
		}, opts)

		ready := make(chan struct{}, contenders)
		start := make(chan struct{})
		var startOnce sync.Once
		closeStart := func() { startOnce.Do(func() { close(start) }) }
		// Registered after newIntegrationGateway so LIFO cleanup releases blocked
		// contenders before gateway teardown.
		t.Cleanup(func() {
			closeStart()
			releaseFn()
		})
		rejected := make(chan httpResult, contenders)
		admitted := make(chan httpResult, contenders)
		var wg sync.WaitGroup
		wg.Add(contenders)
		for i := 0; i < contenders; i++ {
			go func() {
				defer wg.Done()
				ready <- struct{}{}
				<-start
				resp, err := doPostChat(gw, context.Background(), `{"prompt":"burst"}`)
				if err == nil && resp.StatusCode == http.StatusOK {
					admitted <- httpResult{resp: resp}
					return
				}
				rejected <- httpResult{resp: resp, err: err}
			}()
		}

		for i := 0; i < contenders; i++ {
			select {
			case <-ready:
			case <-time.After(2 * time.Second):
				closeStart()
				releaseFn()
				t.Fatalf("timed out waiting for contender %d to reach barrier", i+1)
			}
		}
		closeStart()

		for i := 0; i < limit; i++ {
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				releaseFn()
				t.Fatalf("timed out waiting for admitted request %d", i+1)
			}
		}

		for i := 0; i < contenders-limit; i++ {
			select {
			case res := <-rejected:
				if res.err != nil {
					releaseFn()
					t.Fatalf("rejected contender %d failed with transport error: %v", i+1, res.err)
				}
				body := readBodyString(t, res.resp)
				if res.resp.StatusCode != http.StatusTooManyRequests || res.resp.Header.Get("Retry-After") != "1" {
					t.Errorf("expected 429 + Retry-After: 1, got %d ra=%q body=%s",
						res.resp.StatusCode, res.resp.Header.Get("Retry-After"), body)
				}
			case <-time.After(2 * time.Second):
				releaseFn()
				t.Fatalf("timed out waiting for rejected contender %d", i+1)
			}
		}

		releaseFn()
		waitWG(t, &wg, 2*time.Second, "admission contenders did not finish")
		for i := 0; i < limit; i++ {
			select {
			case res := <-admitted:
				if res.err != nil {
					t.Fatalf("admitted request %d failed: %v", i+1, res.err)
				}
				_ = readBodyString(t, res.resp)
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for admitted result %d", i+1)
			}
		}

		// Confirm admission slot returned cleanly.
		followUp := postChat(t, gw, context.Background(), `{"prompt":"after"}`)
		followBody := readBodyString(t, followUp)
		if followUp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 after admission release, got %d body=%s", followUp.StatusCode, followBody)
		}
		assertBalanced(t, gw)
	})

	t.Run("worker saturation returns 503 non-streaming and 200 SSE error streaming", func(t *testing.T) {
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(releaseFn)

		opts := defaultGWOptions()
		opts.workerMaxConc = 1

		gw := newIntegrationGateway(t, []http.HandlerFunc{
			func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				entered <- struct{}{}
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"ok","model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"held"}}],"usage":{"completion_tokens":1}}`))
			},
		}, opts)

		firstDone := make(chan httpResult, 1)
		go func() {
			resp, err := doPostChat(gw, context.Background(), `{"prompt":"hold"}`)
			firstDone <- httpResult{resp: resp, err: err}
		}()

		select {
		case <-entered:
		case <-time.After(time.Second):
			releaseFn()
			t.Fatal("holding request never entered upstream")
		}

		// Non-streaming overload -> 503 + Retry-After: 1.
		nsResp := postChat(t, gw, context.Background(), `{"prompt":"ns-overflow"}`)
		nsBody := readBodyString(t, nsResp)
		if nsResp.StatusCode != http.StatusServiceUnavailable || nsResp.Header.Get("Retry-After") != "1" {
			t.Fatalf("expected 503 + Retry-After: 1, got %d ra=%q body=%s",
				nsResp.StatusCode, nsResp.Header.Get("Retry-After"), nsBody)
		}

		// Streaming overload (Option 2) -> 200 text/event-stream error without [DONE].
		sResp := postChat(t, gw, context.Background(), `{"prompt":"sse-overflow","stream":true}`)
		sBody := readBodyString(t, sResp)
		if sResp.StatusCode != http.StatusOK || !strings.Contains(sResp.Header.Get("Content-Type"), "text/event-stream") {
			t.Fatalf("expected 200 text/event-stream, got %d ct=%q body=%s",
				sResp.StatusCode, sResp.Header.Get("Content-Type"), sBody)
		}
		if !strings.Contains(sBody, `"error":`) || !strings.Contains(sBody, cluster.ErrWorkerOverloaded.Error()) || strings.Contains(sBody, "data: [DONE]") {
			t.Fatalf("unexpected streaming overload payload: %s", sBody)
		}

		releaseFn()
		var firstRes httpResult
		select {
		case firstRes = <-firstDone:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for held request to finish")
		}
		if firstRes.err != nil {
			t.Fatalf("held request failed: %v", firstRes.err)
		}
		_ = readBodyString(t, firstRes.resp)
		if firstRes.resp.StatusCode != http.StatusOK {
			t.Fatalf("expected held request 200, got %d", firstRes.resp.StatusCode)
		}
		if gw.workers[0].Breaker.State() != cluster.StateHealthy {
			t.Fatalf("expected breaker Healthy on worker saturation, got %s", gw.workers[0].Breaker.State())
		}
		assertBalanced(t, gw)
	})

	t.Run("full queue returns 429 with Retry-After", func(t *testing.T) {
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(releaseFn)

		opts := defaultGWOptions()
		opts.queueCap = 1
		opts.maxBatchSize = 1
		opts.maxInFlightBatches = 1

		gw := newIntegrationGateway(t, []http.HandlerFunc{
			func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				select {
				case entered <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"ok","model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],"usage":{"completion_tokens":1}}`))
			},
		}, opts)

		activeDone := make(chan httpResult, 1)
		queuedDone := make(chan httpResult, 1)
		go func() {
			resp, err := doPostChat(gw, context.Background(), `{"prompt":"active"}`)
			activeDone <- httpResult{resp: resp, err: err}
		}()
		select {
		case <-entered:
		case <-time.After(time.Second):
			releaseFn()
			t.Fatal("first request never reached upstream")
		}

		// Fill the single remaining queue slot behind the saturated batcher semaphore.
		go func() {
			resp, err := doPostChat(gw, context.Background(), `{"prompt":"queued"}`)
			queuedDone <- httpResult{resp: resp, err: err}
		}()
		waitUntil(t, time.Second, func() bool { return gw.queue.Len() == 1 }, "expected queue filled to 1")

		overflow := postChat(t, gw, context.Background(), `{"prompt":"overflow"}`)
		overBody := readBodyString(t, overflow)
		if overflow.StatusCode != http.StatusTooManyRequests || overflow.Header.Get("Retry-After") != "1" {
			t.Fatalf("expected 429 + Retry-After: 1 on full queue, got %d ra=%q body=%s",
				overflow.StatusCode, overflow.Header.Get("Retry-After"), overBody)
		}

		releaseFn()
		for _, tc := range []struct {
			name string
			ch   <-chan httpResult
		}{
			{"active", activeDone},
			{"queued", queuedDone},
		} {
			select {
			case res := <-tc.ch:
				if res.err != nil {
					t.Fatalf("%s request failed: %v", tc.name, res.err)
				}
				body := readBodyString(t, res.resp)
				if res.resp.StatusCode != http.StatusOK {
					t.Fatalf("%s request expected 200, got %d body=%s", tc.name, res.resp.StatusCode, body)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for %s request to finish", tc.name)
			}
		}
		assertBalanced(t, gw)
	})
}

func TestE2E_ValidationAndBodySizeLimits(t *testing.T) {
	opts := defaultGWOptions()
	opts.maxBodyBytes = 128
	gw := newIntegrationGateway(t, []http.HandlerFunc{jsonCompletionHandler("ok")}, opts)

	// Oversized chat body -> 413.
	overChat := fmt.Sprintf(`{"prompt":"%s"}`, strings.Repeat("x", 200))
	resp := postChat(t, gw, context.Background(), overChat)
	body := readBodyString(t, resp)
	if resp.StatusCode != http.StatusRequestEntityTooLarge || !strings.Contains(body, "request_body_too_large") {
		t.Fatalf("expected 413 request_body_too_large, got %d body=%s", resp.StatusCode, body)
	}

	// Bad chat payloads -> 400.
	for _, tc := range []struct {
		name string
		body string
	}{
		{"empty object", `{}`},
		{"malformed json", `{bad`},
		{"trailing json", `{"prompt":"hi"} {}`},
		{"negative max_tokens", `{"prompt":"hi","max_tokens":-1}`},
		{"temperature out of range", `{"prompt":"hi","temperature":2.5}`},
		{"invalid routing strategy", `{"prompt":"hi","routing_strategy":"unknown"}`},
	} {
		r := postChat(t, gw, context.Background(), tc.body)
		b := readBodyString(t, r)
		if r.StatusCode != http.StatusBadRequest || !strings.Contains(b, `"error":`) {
			t.Fatalf("%s: expected 400 JSON error, got %d body=%s", tc.name, r.StatusCode, b)
		}
	}

	// Admin toggle-failure oversized -> 413 and unknown field -> 400.
	overAdmin := fmt.Sprintf(`{"worker_id":"%s"}`, strings.Repeat("w", 70*1024))
	rOver, err := gw.client.Post(gw.server.URL+"/api/v1/workers/toggle-failure", "application/json", strings.NewReader(overAdmin))
	if err != nil {
		t.Fatalf("POST toggle-failure oversized failed: %v", err)
	}
	_ = readBodyString(t, rOver)
	if rOver.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected admin 413, got %d", rOver.StatusCode)
	}

	rUnk, err := gw.client.Post(gw.server.URL+"/api/v1/workers/toggle-failure", "application/json", bytes.NewBufferString(`{"worker_id":"Worker-1","extra":1}`))
	if err != nil {
		t.Fatalf("POST toggle-failure unknown failed: %v", err)
	}
	_ = readBodyString(t, rUnk)
	if rUnk.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected admin 400 on unknown field, got %d", rUnk.StatusCode)
	}

	// Admin batcher config invalid -> 400, valid -> 200.
	rBadCfg, err := gw.client.Post(gw.server.URL+"/api/v1/config/batcher", "application/json", strings.NewReader(`{"max_batch_size":0,"batch_timeout_ms":10}`))
	if err != nil {
		t.Fatalf("POST batcher config invalid failed: %v", err)
	}
	_ = readBodyString(t, rBadCfg)
	if rBadCfg.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected batcher config 400, got %d", rBadCfg.StatusCode)
	}

	rOKCfg, err := gw.client.Post(gw.server.URL+"/api/v1/config/batcher", "application/json", strings.NewReader(`{"max_batch_size":4,"batch_timeout_ms":5}`))
	if err != nil {
		t.Fatalf("POST batcher config valid failed: %v", err)
	}
	_ = readBodyString(t, rOKCfg)
	if rOKCfg.StatusCode != http.StatusOK {
		t.Fatalf("expected batcher config 200, got %d", rOKCfg.StatusCode)
	}

	if snap := gw.metrics.Snapshot(); snap.TotalRequests != 0 {
		t.Fatalf("expected invalid requests not to increment TotalRequests, got %d", snap.TotalRequests)
	}
	assertBalanced(t, gw)
}

func TestE2E_GracefulShutdownDrainsAndRejectsLateRequests(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseFn)

	gw := newIntegrationGateway(t, []http.HandlerFunc{
		func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			entered <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"ok","model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"drained"}}],"usage":{"completion_tokens":1}}`))
		},
	}, defaultGWOptions())

	inFlightDone := make(chan httpResult, 1)
	go func() {
		resp, err := doPostChat(gw, context.Background(), `{"prompt":"in-flight"}`)
		inFlightDone <- httpResult{resp: resp, err: err}
	}()

	select {
	case <-entered:
	case <-time.After(time.Second):
		releaseFn()
		t.Fatal("in-flight request never reached upstream")
	}

	// Close queue first (Stage 2.6 order) and start deadline-bounded batcher shutdown.
	gw.queue.Close()
	shutdownErr := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		shutdownErr <- gw.batcher.Shutdown(ctx)
	}()

	// Late HTTP request must be rejected with 503 + Retry-After: 1 (queue_closed).
	lateResp := postChat(t, gw, context.Background(), `{"prompt":"late"}`)
	lateBody := readBodyString(t, lateResp)
	if lateResp.StatusCode != http.StatusServiceUnavailable || lateResp.Header.Get("Retry-After") != "1" {
		t.Fatalf("expected 503 + Retry-After: 1 for late request, got %d ra=%q body=%s",
			lateResp.StatusCode, lateResp.Header.Get("Retry-After"), lateBody)
	}
	if !strings.Contains(lateBody, "queue_closed") {
		t.Fatalf("expected queue_closed code, got %s", lateBody)
	}

	// Release in-flight request within deadline -> completes cleanly.
	releaseFn()
	var inFlightRes httpResult
	select {
	case inFlightRes = <-inFlightDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for in-flight request to finish")
	}
	if inFlightRes.err != nil {
		t.Fatalf("in-flight request failed: %v", inFlightRes.err)
	}
	body := readBodyString(t, inFlightRes.resp)
	if inFlightRes.resp.StatusCode != http.StatusOK || !strings.Contains(body, "drained") {
		t.Fatalf("expected in-flight request 200 drained, got %d body=%s", inFlightRes.resp.StatusCode, body)
	}

	select {
	case err := <-shutdownErr:
		if err != nil {
			t.Fatalf("expected nil batcher shutdown error, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("batcher shutdown did not return after draining")
	}
	assertBalanced(t, gw)
}

func TestE2E_GracefulShutdownDeadlineCancelsInFlight(t *testing.T) {
	entered := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	var gw *integrationGateway

	gw = newIntegrationGateway(t, []http.HandlerFunc{
		func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			entered <- struct{}{}
			select {
			case <-r.Context().Done():
				cancelled <- struct{}{}
			case <-gw.abortCh:
			}
		},
	}, defaultGWOptions())

	inFlightDone := make(chan error, 1)
	go func() {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, gw.server.URL+"/v1/chat/completions", strings.NewReader(`{"prompt":"stuck-on-shutdown"}`))
		resp, err := gw.client.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		inFlightDone <- err
	}()

	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("in-flight request never reached upstream")
	}

	gw.queue.Close()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer shutCancel()
	if err := gw.batcher.Shutdown(shutCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded from batcher.Shutdown, got %v", err)
	}

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("upstream did not observe cancellation after batcher shutdown deadline")
	}
	select {
	case <-inFlightDone:
	case <-time.After(time.Second):
		t.Fatal("HTTP client call did not finish after shutdown cancellation")
	}

	if gw.workers[0].Breaker.State() != cluster.StateHealthy {
		t.Fatalf("expected breaker Healthy after shutdown cancellation, got %s", gw.workers[0].Breaker.State())
	}
	assertBalanced(t, gw)
}

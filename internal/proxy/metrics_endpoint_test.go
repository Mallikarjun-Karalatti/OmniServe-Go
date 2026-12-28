package proxy

import (
	"context"
	"encoding/json"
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

func TestPrometheusMetricsEndpointAndLifecycleCounters(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	metrics := telemetry.NewMetricsCollector()
	ring := router.NewHashRing(16)
	reg := cluster.NewClusterRegistry(ring, metrics)
	w := cluster.NewWorkerNode("Worker-1", "http://127.0.0.1:19999", 16, true)
	if err := reg.TryRegisterWorker(w); err != nil {
		t.Fatalf("TryRegisterWorker failed: %v", err)
	}

	q := scheduler.NewBoundedQueue(8, metrics)
	batcher := scheduler.NewDynamicBatcher(q, scheduler.BatchConfig{
		MaxBatchSize: 4,
		BatchTimeout: 5 * time.Millisecond,
	}, reg.ExecuteBatch, metrics)
	batcher.Start(ctx)
	defer func() {
		q.Close()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutCancel()
		_ = batcher.Shutdown(shutCtx)
		reg.Stop()
	}()

	handler := NewProxyHandler(q, reg, metrics, batcher)
	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	// Method checks on /metrics.
	rrPost := httptest.NewRecorder()
	mux.ServeHTTP(rrPost, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if rrPost.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for POST /metrics, got %d", rrPost.Code)
	}
	rrHead := httptest.NewRecorder()
	mux.ServeHTTP(rrHead, httptest.NewRequest(http.MethodHead, "/metrics", nil))
	if rrHead.Code != http.StatusOK || rrHead.Body.Len() != 0 {
		t.Fatalf("expected empty 200 for HEAD /metrics, got code=%d len=%d", rrHead.Code, rrHead.Body.Len())
	}

	// 1. Validation error (400).
	rrBad := httptest.NewRecorder()
	mux.ServeHTTP(rrBad, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`)))
	if rrBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 validation error, got %d", rrBad.Code)
	}

	// 2. Non-streaming success (200).
	rrOK := httptest.NewRecorder()
	mux.ServeHTTP(rrOK, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":false}`)))
	if rrOK.Code != http.StatusOK {
		t.Fatalf("expected 200 non-streaming, got %d body=%s", rrOK.Code, rrOK.Body.String())
	}

	// 3. Streaming SSE success (200 with [DONE]).
	rrSSE := httptest.NewRecorder()
	mux.ServeHTTP(rrSSE, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":true}`)))
	if rrSSE.Code != http.StatusOK || !strings.Contains(rrSSE.Body.String(), "data: [DONE]") {
		t.Fatalf("expected 200 SSE with [DONE], got code=%d body=%s", rrSSE.Code, rrSSE.Body.String())
	}

	// Check JSON /api/v1/metrics retains existing fields plus additive max_concurrent.
	rrJSON := httptest.NewRecorder()
	mux.ServeHTTP(rrJSON, httptest.NewRequest(http.MethodGet, "/api/v1/metrics", nil))
	if rrJSON.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/v1/metrics, got %d", rrJSON.Code)
	}
	var snap telemetry.Snapshot
	if err := json.Unmarshal(rrJSON.Body.Bytes(), &snap); err != nil {
		t.Fatalf("invalid /api/v1/metrics JSON: %v", err)
	}
	if len(snap.Workers) != 1 || snap.Workers[0].MaxConcurrent != 16 {
		t.Fatalf("expected worker max_concurrent=16, got %+v", snap.Workers)
	}

	// Scrape /metrics.
	rrProm := httptest.NewRecorder()
	mux.ServeHTTP(rrProm, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rrProm.Code != http.StatusOK {
		t.Fatalf("expected 200 /metrics, got %d", rrProm.Code)
	}
	ct := rrProm.Header().Get("Content-Type")
	if !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}
	body, _ := io.ReadAll(rrProm.Body)
	prom := string(body)

	expected := []string{
		"omniserve_queue_capacity 8",
		`omniserve_request_outcomes_total{outcome="validation_error"} 1`,
		`omniserve_request_outcomes_total{outcome="success"} 2`,
		"omniserve_request_duration_seconds_count 3",
		"omniserve_queue_wait_seconds_count 2",
		"omniserve_active_streams 0",
		"omniserve_upstream_attempts_total 2",
		`omniserve_worker_max_concurrent{worker="Worker-1"} 16`,
		`omniserve_worker_state{worker="Worker-1",state="Healthy"} 1`,
	}
	for _, want := range expected {
		if !strings.Contains(prom, want) {
			t.Errorf("missing %q in /metrics output:\n%s", want, prom)
		}
	}
}

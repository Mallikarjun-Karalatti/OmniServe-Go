package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSyntheticWorkerHealthJSONSSEAndFailToggle(t *testing.T) {
	w := &syntheticWorker{id: "Worker-Test", defaultTokens: 4}
	mux := w.routes()

	rrH := httptest.NewRecorder()
	mux.ServeHTTP(rrH, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rrH.Code != http.StatusOK || !strings.Contains(rrH.Body.String(), `"synthetic":true`) {
		t.Fatalf("unexpected health response: code=%d body=%s", rrH.Code, rrH.Body.String())
	}

	rrJSON := httptest.NewRecorder()
	mux.ServeHTTP(rrJSON, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)))
	if rrJSON.Code != http.StatusOK || !strings.Contains(rrJSON.Body.String(), "Worker-Test synthetic") {
		t.Fatalf("unexpected non-streaming response: code=%d body=%s", rrJSON.Code, rrJSON.Body.String())
	}

	rrSSE := httptest.NewRecorder()
	mux.ServeHTTP(rrSSE, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)))
	if rrSSE.Code != http.StatusOK || !strings.Contains(rrSSE.Body.String(), "data: [DONE]") {
		t.Fatalf("unexpected SSE response: code=%d body=%s", rrSSE.Code, rrSSE.Body.String())
	}

	rrFail := httptest.NewRecorder()
	mux.ServeHTTP(rrFail, httptest.NewRequest(http.MethodPost, "/admin/fail", strings.NewReader(`{"fail":true}`)))
	if rrFail.Code != http.StatusOK {
		t.Fatalf("expected 200 on toggle fail, got %d", rrFail.Code)
	}
	rrH2 := httptest.NewRecorder()
	mux.ServeHTTP(rrH2, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rrH2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when failing, got %d", rrH2.Code)
	}
}

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// syntheticWorker is a reference OpenAI-compatible HTTP/SSE test worker for
// local demos and Docker Compose. It generates deterministic synthetic tokens
// and does NOT run an actual LLM or GPU inference backend.
type syntheticWorker struct {
	id            string
	ttft          time.Duration
	tokenInterval time.Duration
	defaultTokens int
	failing       atomic.Bool
}

func (w *syntheticWorker) routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", w.handleHealth)
	mux.HandleFunc("POST /v1/chat/completions", w.handleChatCompletions)
	mux.HandleFunc("POST /admin/fail", w.handleToggleFail)
	return mux
}

func (w *syntheticWorker) handleHealth(rw http.ResponseWriter, r *http.Request) {
	rw.Header().Set("Content-Type", "application/json")
	if w.failing.Load() {
		rw.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(rw).Encode(map[string]any{
			"status":    "unhealthy",
			"worker_id": w.id,
			"synthetic": true,
		})
		return
	}
	_ = json.NewEncoder(rw).Encode(map[string]any{
		"status":    "ok",
		"worker_id": w.id,
		"synthetic": true,
	})
}

func (w *syntheticWorker) handleToggleFail(rw http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	var payload struct {
		Fail bool `json:"fail"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(rw, r.Body, 4096))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&payload); err != nil {
		http.Error(rw, err.Error(), http.StatusBadRequest)
		return
	}
	w.failing.Store(payload.Fail)
	rw.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(rw).Encode(map[string]any{
		"worker_id": w.id,
		"failing":   w.failing.Load(),
		"synthetic": true,
	})
}

func sleepWithCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (w *syntheticWorker) handleChatCompletions(rw http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()
	body, err := io.ReadAll(http.MaxBytesReader(rw, r.Body, 1<<20))
	if err != nil {
		http.Error(rw, "failed to read request", http.StatusBadRequest)
		return
	}

	if w.failing.Load() {
		rw.Header().Set("Content-Type", "application/json")
		rw.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(rw).Encode(map[string]any{
			"error": map[string]string{
				"message": fmt.Sprintf("synthetic worker %s is in simulated failure mode", w.id),
				"type":    "server_error",
			},
		})
		return
	}

	var req struct {
		Model     string `json:"model"`
		Stream    bool   `json:"stream"`
		MaxTokens int    `json:"max_tokens"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(rw, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.Model == "" {
		req.Model = "synthetic-demo-model"
	}

	tokens := []string{
		fmt.Sprintf("[%s synthetic]", w.id), " HTTP", " worker", " streaming",
		" via", " OmniServe-Go", " (not", " a", " real", " LLM", " backend).",
	}
	count := req.MaxTokens
	if count <= 0 {
		count = w.defaultTokens
	}
	if count <= 0 || count > len(tokens) {
		count = len(tokens)
	}

	if !sleepWithCtx(r.Context(), w.ttft) {
		return
	}

	if !req.Stream {
		var sb strings.Builder
		for i := 0; i < count; i++ {
			sb.WriteString(tokens[i])
		}
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode(map[string]any{
			"id":    fmt.Sprintf("syn-%s-%d", w.id, time.Now().UnixNano()),
			"model": req.Model,
			"choices": []map[string]any{
				{
					"index":   0,
					"message": map[string]string{"role": "assistant", "content": sb.String()},
				},
			},
			"usage": map[string]int{
				"prompt_tokens":     8,
				"completion_tokens": count,
				"total_tokens":      8 + count,
			},
		})
		return
	}

	flusher, ok := rw.(http.Flusher)
	if !ok {
		http.Error(rw, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	rw.Header().Set("Content-Type", "text/event-stream")
	rw.Header().Set("Cache-Control", "no-cache")
	rw.Header().Set("Connection", "keep-alive")
	rw.WriteHeader(http.StatusOK)
	flusher.Flush()

	for i := 0; i < count; i++ {
		chunk, _ := json.Marshal(map[string]any{
			"choices": []map[string]any{
				{"delta": map[string]string{"content": tokens[i]}},
			},
		})
		if _, err := fmt.Fprintf(rw, "data: %s\n\n", chunk); err != nil {
			return
		}
		flusher.Flush()
		if i < count-1 && !sleepWithCtx(r.Context(), w.tokenInterval) {
			return
		}
	}
	_, _ = io.WriteString(rw, "data: [DONE]\n\n")
	flusher.Flush()
}

func main() {
	id := flag.String("id", "Worker-1", "Worker identifier")
	addr := flag.String("addr", ":9001", "Listen address")
	ttftMs := flag.Int("ttft-ms", 15, "Synthetic TTFT delay in ms")
	tokenMs := flag.Int("token-ms", 10, "Synthetic inter-token delay in ms")
	defaultTokens := flag.Int("default-tokens", 11, "Default synthetic token count")
	fail := flag.Bool("fail", false, "Start in simulated failure mode")
	shutdownTimeout := flag.Duration("shutdown-timeout", 5*time.Second, "Graceful shutdown timeout")
	flag.Parse()

	w := &syntheticWorker{
		id:            *id,
		ttft:          time.Duration(*ttftMs) * time.Millisecond,
		tokenInterval: time.Duration(*tokenMs) * time.Millisecond,
		defaultTokens: *defaultTokens,
	}
	w.failing.Store(*fail)

	srv := &http.Server{
		Addr:         *addr,
		Handler:      w.routes(),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 0,
		IdleTimeout:  120 * time.Second,
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	go func() {
		log.Printf("OmniServe synthetic HTTP/SSE worker %s listening on %s (NOT a real LLM/GPU backend)\n", *id, *addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Synthetic worker %s failed: %v\n", *id, err)
		}
	}()

	sig := <-sigCh
	log.Printf("Worker %s received %s, shutting down...\n", *id, sig)
	ctx, cancel := context.WithTimeout(context.Background(), *shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		_ = srv.Close()
	}
	signal.Stop(sigCh)
}

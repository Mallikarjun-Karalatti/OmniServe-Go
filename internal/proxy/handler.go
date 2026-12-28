package proxy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"omniserve/internal/cluster"
	"omniserve/internal/router"
	"omniserve/internal/scheduler"
	"omniserve/internal/telemetry"
)

// ChatCompletionRequest represents an incoming OpenAI-compatible JSON payload.
type ChatCompletionRequest struct {
	Model           string                  `json:"model"`
	Messages        []scheduler.ChatMessage `json:"messages"`
	Prompt          string                  `json:"prompt,omitempty"`
	Stream          bool                    `json:"stream"`
	MaxTokens       int                     `json:"max_tokens,omitempty"`
	Temperature     float64                 `json:"temperature,omitempty"`
	Priority        int                     `json:"priority,omitempty"`
	RoutingStrategy string                  `json:"routing_strategy,omitempty"`
}

// ChatCompletionResponse is the non-streaming OpenAI chat completion format.
type ChatCompletionResponse struct {
	ID                string         `json:"id"`
	Object            string         `json:"object"`
	Created           int64          `json:"created"`
	Model             string         `json:"model"`
	SystemFingerprint string         `json:"system_fingerprint,omitempty"`
	Choices           []ChatChoice   `json:"choices"`
	Usage             UsageTelemetry `json:"usage"`
}

// ChatChoice is a single completion alternative.
type ChatChoice struct {
	Index        int                   `json:"index"`
	Message      scheduler.ChatMessage `json:"message"`
	FinishReason string                `json:"finish_reason"`
}

// UsageTelemetry reports token usage.
type UsageTelemetry struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

const (
	defaultMaxRequestBodyBytes   int64 = 1 << 20  // 1 MiB for /v1/chat/completions
	maxAdminRequestBodyBytes     int64 = 64 << 10 // 64 KiB for admin POST endpoints
	maxBatchSizeConfigLimit            = 1024
	maxBatchTimeoutMsConfigLimit       = 60000
)

// ProxyHandler encapsulates HTTP endpoints for the OmniServe-Go gateway.
type ProxyHandler struct {
	queue               *scheduler.BoundedQueue
	registry            *cluster.ClusterRegistry
	metrics             *telemetry.MetricsCollector
	batcher             *scheduler.DynamicBatcher
	requestTimeout      atomic.Int64 // Optional per-request gateway timeout in nanoseconds (0 = disabled).
	maxRequestBodyBytes atomic.Int64 // Optional /v1/chat/completions body limit in bytes (0 = default 1 MiB).
	maxInFlightRequests atomic.Int64 // Optional admission limit across HTTP handlers (0 = disabled).
	inFlightRequests    atomic.Int64 // Current admitted HTTP requests (including streaming).
}

// SetMaxRequestBodyBytes configures the maximum accepted request body size for
// /v1/chat/completions. Non-positive values are ignored so an existing valid
// limit (or the 1 MiB default) is preserved.
func (p *ProxyHandler) SetMaxRequestBodyBytes(n int64) {
	if n <= 0 {
		return
	}
	p.maxRequestBodyBytes.Store(n)
}

func (p *ProxyHandler) requestBodyLimit() int64 {
	if n := p.maxRequestBodyBytes.Load(); n > 0 {
		return n
	}
	return defaultMaxRequestBodyBytes
}

func writeJSONError(w http.ResponseWriter, status int, errType, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]string{
			"message": msg,
			"type":    errType,
			"code":    code,
		},
	})
}

func decodeJSONStrict(w http.ResponseWriter, r *http.Request, maxBytes int64, disallowUnknown bool, dst any) bool {
	if r.Body == nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "Request body is empty.")
		return false
	}
	defer r.Body.Close()

	limited := http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(limited)
	if disallowUnknown {
		dec.DisallowUnknownFields()
	}

	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "request_body_too_large",
				"Request body exceeds maximum allowed size.")
			return false
		}
		if errors.Is(err, io.EOF) {
			writeJSONError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "Request body is empty.")
			return false
		}
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "Invalid JSON payload: "+err.Error())
		return false
	}

	// Reject trailing non-whitespace JSON tokens (e.g., "{} {}" or "{} garbage").
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "request_body_too_large",
				"Request body exceeds maximum allowed size.")
			return false
		}
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", "Request body must contain a single JSON object.")
		return false
	}

	return true
}

func validateChatCompletionRequest(req *ChatCompletionRequest, headerStrategy string) (routingStrategy string, errCode string, errMsg string) {
	if len(req.Messages) == 0 && strings.TrimSpace(req.Prompt) == "" {
		return "", "missing_prompt", "Request must include non-empty messages or prompt."
	}

	for _, msg := range req.Messages {
		if strings.TrimSpace(msg.Role) == "" {
			return "", "invalid_message_role", "Each message must include a non-empty role."
		}
	}

	if req.MaxTokens < 0 {
		return "", "invalid_max_tokens", "max_tokens must be greater than or equal to 0."
	}

	if math.IsNaN(req.Temperature) || math.IsInf(req.Temperature, 0) || req.Temperature < 0 || req.Temperature > 2 {
		return "", "invalid_temperature", "temperature must be between 0 and 2."
	}

	// Preserve existing precedence: body routing_strategy overrides X-Routing-Strategy;
	// empty in both defaults to prefix-hash.
	routingStrategy = req.RoutingStrategy
	if routingStrategy == "" {
		routingStrategy = headerStrategy
	}
	if routingStrategy == "" {
		routingStrategy = "prefix-hash"
	}
	switch routingStrategy {
	case "prefix-hash", "round-robin", "random":
	default:
		return "", "invalid_routing_strategy", "routing_strategy must be one of: prefix-hash, round-robin, random."
	}

	return routingStrategy, "", ""
}

// SetMaxInFlightRequests configures an optional gateway-wide admission cap
// covering requests from admission through HTTP handler completion (including
// streaming responses). Non-positive values disable the cap (default 0).
func (p *ProxyHandler) SetMaxInFlightRequests(n int) {
	if n <= 0 {
		p.maxInFlightRequests.Store(0)
		return
	}
	p.maxInFlightRequests.Store(int64(n))
}

func (p *ProxyHandler) tryAcquireAdmission() bool {
	limit := p.maxInFlightRequests.Load()
	for {
		curr := p.inFlightRequests.Load()
		if limit > 0 && curr >= limit {
			return false
		}
		if p.inFlightRequests.CompareAndSwap(curr, curr+1) {
			return true
		}
	}
}

func (p *ProxyHandler) releaseAdmission() {
	p.inFlightRequests.Add(-1)
}

// SetRequestTimeout configures an optional per-request gateway timeout.
// Non-positive values are ignored so an existing valid configuration is preserved.
func (p *ProxyHandler) SetRequestTimeout(d time.Duration) {
	if d <= 0 {
		return
	}
	p.requestTimeout.Store(int64(d))
}

func writeGatewayTimeout(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusGatewayTimeout)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]string{
			"message": "Gateway request deadline exceeded.",
			"type":    "server_error",
			"code":    "gateway_timeout",
		},
	})
}

// NewProxyHandler instantiates the HTTP gateway handler.
func NewProxyHandler(
	queue *scheduler.BoundedQueue,
	registry *cluster.ClusterRegistry,
	metrics *telemetry.MetricsCollector,
	batcher *scheduler.DynamicBatcher,
) *ProxyHandler {
	return &ProxyHandler{
		queue:    queue,
		registry: registry,
		metrics:  metrics,
		batcher:  batcher,
	}
}

// RegisterRoutes registers all gateway API and inference endpoints.
func (p *ProxyHandler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/v1/chat/completions", p.HandleChatCompletions)
	mux.HandleFunc("/api/v1/metrics", p.HandleMetrics)
	mux.HandleFunc("/api/v1/stream/metrics", p.HandleStreamMetrics)
	mux.HandleFunc("/api/v1/workers", p.HandleWorkers)
	mux.HandleFunc("/api/v1/workers/toggle-failure", p.HandleToggleWorkerFailure)
	mux.HandleFunc("/api/v1/config/batcher", p.HandleBatcherConfig)
	mux.HandleFunc("/metrics", p.HandlePrometheusMetrics)
	mux.HandleFunc("/health", p.HandleHealth)
}

// HandleChatCompletions processes OpenAI-compatible chat completion requests.
func (p *ProxyHandler) HandleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	reqStart := time.Now()
	outcome := ""
	defer func() {
		if p.metrics != nil {
			p.metrics.ObserveRequestDuration(time.Since(reqStart))
			if outcome != "" {
				p.metrics.RecordRequestOutcome(outcome)
			}
		}
	}()

	var reqPayload ChatCompletionRequest
	// Allow unknown fields on /v1/chat/completions for OpenAI client compatibility.
	if !decodeJSONStrict(w, r, p.requestBodyLimit(), false, &reqPayload) {
		outcome = "validation_error"
		return
	}

	routingStrategy, errCode, errMsg := validateChatCompletionRequest(&reqPayload, r.Header.Get("X-Routing-Strategy"))
	if errCode != "" {
		outcome = "validation_error"
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", errCode, errMsg)
		return
	}

	// Priority header or body override
	priority := reqPayload.Priority
	if headerPriority := r.Header.Get("X-Priority"); headerPriority != "" {
		if headerPriority == "high" {
			priority = 10
		}
	}

	if reqPayload.Model == "" {
		reqPayload.Model = "omniserve-llama-3"
	}

	// Extract system prefix and compute 64-bit FNV hash for KV-cache affinity
	prefix, prefixHash := router.ExtractAndHash(reqPayload.Messages, reqPayload.Prompt)

	reqID := generateRequestID()
	reqTimeout := time.Duration(p.requestTimeout.Load())
	var reqCtx context.Context
	var cancel context.CancelFunc
	if reqTimeout > 0 {
		reqCtx, cancel = context.WithTimeout(r.Context(), reqTimeout)
	} else {
		reqCtx, cancel = context.WithCancel(r.Context())
	}
	defer cancel()

	// Avoid turning already-cancelled or expired callers into overload rejections.
	if err := reqCtx.Err(); err != nil {
		if r.Context().Err() != nil {
			outcome = "cancelled"
			return
		}
		if errors.Is(err, context.DeadlineExceeded) {
			outcome = "gateway_timeout"
			writeGatewayTimeout(w)
		}
		return
	}

	if !p.tryAcquireAdmission() {
		outcome = "admission_rejected"
		w.Header().Set("Retry-After", "1")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]string{
				"message": "Gateway admission limit reached (429 Too Many Requests). Backpressure active.",
				"type":    "rate_limit_error",
				"code":    "admission_limit_exceeded",
			},
		})
		return
	}
	defer p.releaseAdmission()

	req := &scheduler.Request{
		ID:              reqID,
		Model:           reqPayload.Model,
		Prompt:          prefix,
		RawPrompt:       reqPayload.Prompt,
		Messages:        reqPayload.Messages,
		PrefixHash:      prefixHash,
		ResponseChan:    make(chan scheduler.StreamChunk, 64),
		Context:         reqCtx,
		CancelFunc:      cancel,
		Priority:        priority,
		ArrivalTime:     time.Now(),
		MaxTokens:       reqPayload.MaxTokens,
		Temperature:     reqPayload.Temperature,
		Stream:          reqPayload.Stream,
		RoutingStrategy: routingStrategy,
	}

	// Track active request count; once enqueued, ExecuteRequest owns decrementing it.
	p.metrics.IncActiveRequests()

	// Push to bounded queue with backpressure (429 on full, 503 on closed/other failure).
	if err := p.queue.Push(req); err != nil {
		p.metrics.DecActiveRequests(false)

		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			if r.Context().Err() != nil {
				outcome = "cancelled"
				return
			}
			if errors.Is(err, context.DeadlineExceeded) {
				outcome = "gateway_timeout"
				writeGatewayTimeout(w)
			}
			return
		}

		w.Header().Set("Content-Type", "application/json")
		switch {
		case errors.Is(err, scheduler.ErrQueueFull):
			outcome = "queue_full"
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": map[string]string{
					"message": "Gateway queue capacity reached (429 Too Many Requests). Backpressure active.",
					"type":    "rate_limit_error",
					"code":    "queue_capacity_exceeded",
				},
			})
		case errors.Is(err, scheduler.ErrQueueClosed):
			outcome = "queue_closed"
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": map[string]string{
					"message": "Gateway is shutting down and not accepting new requests.",
					"type":    "server_error",
					"code":    "queue_closed",
				},
			})
		default:
			outcome = "upstream_error"
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": map[string]string{
					"message": "Failed to enqueue inference request.",
					"type":    "server_error",
					"code":    "enqueue_failed",
				},
			})
		}
		return
	}

	// SSE Streaming response. Never write a second HTTP response after streaming returns;
	// StreamSSEResponse commits 200 text/event-stream before reading the first chunk, so
	// post-enqueue errors (including ErrWorkerOverloaded / ErrNoAvailableWorkers) emit an
	// SSE error event without data: [DONE] rather than a post-commit HTTP 503 / Retry-After.
	if reqPayload.Stream {
		err := streamSSEResponse(w, r, req, reqPayload.Model, p.metrics)
		switch {
		case err == nil:
			outcome = "success"
		case r.Context().Err() != nil:
			outcome = "cancelled"
		case errors.Is(err, cluster.ErrWorkerOverloaded), errors.Is(err, cluster.ErrNoAvailableWorkers):
			outcome = "worker_overloaded"
		default:
			outcome = "upstream_error"
		}
		return
	}

	// Non-streaming response: accumulate all tokens while respecting client cancellation
	// and any optional gateway-configured request deadline.
	var sb strings.Builder
	var lastChunk scheduler.StreamChunk
	sawLast := false
readLoop:
	for !sawLast {
		select {
		case <-r.Context().Done():
			outcome = "cancelled"
			return
		case <-reqCtx.Done():
			if r.Context().Err() != nil {
				outcome = "cancelled"
				return
			}
			if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
				outcome = "gateway_timeout"
				writeGatewayTimeout(w)
			}
			return
		case chunk, ok := <-req.ResponseChan:
			if !ok {
				break readLoop
			}
			if chunk.Err != nil {
				// Non-streaming requests have not committed headers yet, so worker
				// overload/unavailability returns HTTP 503 with Retry-After: 1.
				if errors.Is(chunk.Err, cluster.ErrWorkerOverloaded) || errors.Is(chunk.Err, cluster.ErrNoAvailableWorkers) {
					outcome = "worker_overloaded"
					w.Header().Set("Retry-After", "1")
					http.Error(w, chunk.Err.Error(), http.StatusServiceUnavailable)
					return
				}
				var upstreamErr *cluster.UpstreamError
				if errors.As(chunk.Err, &upstreamErr) && upstreamErr.StatusCode >= 400 && upstreamErr.StatusCode <= 599 {
					if upstreamErr.StatusCode >= 400 && upstreamErr.StatusCode < 500 && upstreamErr.StatusCode != http.StatusRequestTimeout && upstreamErr.StatusCode != http.StatusTooManyRequests {
						outcome = "client_error"
					} else {
						outcome = "upstream_error"
					}
					http.Error(w, chunk.Err.Error(), upstreamErr.StatusCode)
					return
				}
				outcome = "upstream_error"
				http.Error(w, chunk.Err.Error(), http.StatusInternalServerError)
				return
			}
			// Preserve final chunk content before stopping on IsLast.
			sb.WriteString(chunk.Content)
			lastChunk = chunk
			if chunk.IsLast {
				sawLast = true
			}
		}
	}

	if !sawLast {
		if r.Context().Err() != nil {
			outcome = "cancelled"
			return
		}
		if errors.Is(reqCtx.Err(), context.DeadlineExceeded) {
			outcome = "gateway_timeout"
			writeGatewayTimeout(w)
			return
		}
		outcome = "upstream_error"
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]string{
				"message": "Upstream stream closed before completion.",
				"type":    "server_error",
				"code":    "incomplete_stream",
			},
		})
		return
	}

	fullResponse := ChatCompletionResponse{
		ID:                req.ID,
		Object:            "chat.completion",
		Created:           time.Now().Unix(),
		Model:             reqPayload.Model,
		SystemFingerprint: lastChunk.WorkerID,
		Choices: []ChatChoice{
			{
				Index: 0,
				Message: scheduler.ChatMessage{
					Role:    "assistant",
					Content: sb.String(),
				},
				FinishReason: "stop",
			},
		},
		Usage: UsageTelemetry{
			PromptTokens:     len(prefix) / 4,
			CompletionTokens: lastChunk.TotalTokens,
			TotalTokens:      (len(prefix) / 4) + lastChunk.TotalTokens,
		},
	}

	outcome = "success"
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(fullResponse)
}

// HandlePrometheusMetrics exposes gateway, scheduler, streaming, retry, membership,
// and worker metrics in Prometheus text exposition format (version 0.0.4).
func (p *ProxyHandler) HandlePrometheusMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	if r.Method == http.MethodHead || p.metrics == nil {
		return
	}
	var workers []telemetry.WorkerSnapshot
	if p.registry != nil {
		workers = p.registry.Snapshots()
	}
	_ = p.metrics.WritePrometheus(w, workers)
}

// HandleMetrics returns the latest telemetry snapshot as JSON.
func (p *ProxyHandler) HandleMetrics(w http.ResponseWriter, r *http.Request) {
	snap := p.metrics.Snapshot()
	snap.Workers = p.registry.Snapshots()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(snap)
}

// HandleStreamMetrics streams telemetry ticks every 500ms via SSE.
func (p *ProxyHandler) HandleStreamMetrics(w http.ResponseWriter, r *http.Request) {
	StreamMetricsSSE(r.Context(), w, r, 500*time.Millisecond, func() any {
		snap := p.metrics.Snapshot()
		snap.Workers = p.registry.Snapshots()
		return snap
	})
}

// HandleWorkers lists all worker node statuses.
func (p *ProxyHandler) HandleWorkers(w http.ResponseWriter, r *http.Request) {
	workers := p.registry.Snapshots()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(workers)
}

// HandleToggleWorkerFailure allows UI/benchmarks to simulate node dropouts or recovery.
func (p *ProxyHandler) HandleToggleWorkerFailure(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload struct {
		WorkerID string `json:"worker_id"`
		Fail     bool   `json:"fail"`
	}
	if !decodeJSONStrict(w, r, maxAdminRequestBodyBytes, true, &payload) {
		return
	}
	payload.WorkerID = strings.TrimSpace(payload.WorkerID)
	if payload.WorkerID == "" {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", "invalid_worker_id", "worker_id must be non-empty.")
		return
	}

	err := p.registry.ToggleWorkerFailure(payload.WorkerID, payload.Fail)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success":   true,
		"worker_id": payload.WorkerID,
		"failed":    payload.Fail,
	})
}

// HandleBatcherConfig allows adjusting batcher parameters at runtime.
func (p *ProxyHandler) HandleBatcherConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	var cfg struct {
		MaxBatchSize   int `json:"max_batch_size"`
		BatchTimeoutMs int `json:"batch_timeout_ms"`
	}
	if !decodeJSONStrict(w, r, maxAdminRequestBodyBytes, true, &cfg) {
		return
	}
	if cfg.MaxBatchSize < 1 || cfg.MaxBatchSize > maxBatchSizeConfigLimit {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", "invalid_max_batch_size",
			"max_batch_size must be between 1 and 1024.")
		return
	}
	if cfg.BatchTimeoutMs < 1 || cfg.BatchTimeoutMs > maxBatchTimeoutMsConfigLimit {
		writeJSONError(w, http.StatusBadRequest, "invalid_request_error", "invalid_batch_timeout_ms",
			"batch_timeout_ms must be between 1 and 60000.")
		return
	}

	p.batcher.UpdateConfig(scheduler.BatchConfig{
		MaxBatchSize: cfg.MaxBatchSize,
		BatchTimeout: time.Duration(cfg.BatchTimeoutMs) * time.Millisecond,
	})

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"success":          true,
		"max_batch_size":   cfg.MaxBatchSize,
		"batch_timeout_ms": cfg.BatchTimeoutMs,
	})
}

// HandleHealth provides a quick liveness check.
func (p *ProxyHandler) HandleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{
		"status":  "ok",
		"service": "omniserve-go",
	})
}

// WithCORS wraps an http.Handler with cross-origin headers for Vite UI integration.
func WithCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS, PUT, DELETE")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Routing-Strategy, X-Priority")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func generateRequestID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return "chatcmpl-" + hex.EncodeToString(b)
}

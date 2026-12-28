package telemetry

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
)

var (
	requestDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
	ttftBuckets            = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	queueWaitBuckets       = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}
	batchBucketOrder       = []string{"1", "2-7", "8-15", "16-31", "32+"}
	workerStateOrder       = []string{"Healthy", "Degraded", "HalfOpen", "Dead"}
)

// Histogram tracks cumulative bucket counts, total count, and sum for Prometheus exposition.
type Histogram struct {
	mu      sync.RWMutex
	bounds  []float64
	buckets []uint64 // non-cumulative counts per upper bound
	count   uint64
	sum     float64
}

// HistogramSnapshot is a consistent point-in-time view of a Histogram.
type HistogramSnapshot struct {
	Bounds            []float64
	CumulativeBuckets []uint64
	Count             uint64
	Sum               float64
}

// NewHistogram creates a histogram with strictly ascending upper bounds.
func NewHistogram(bounds []float64) *Histogram {
	cp := make([]float64, len(bounds))
	copy(cp, bounds)
	return &Histogram{
		bounds:  cp,
		buckets: make([]uint64, len(cp)),
	}
}

// Observe records one non-negative sample. NaN and Inf are ignored.
func (h *Histogram) Observe(v float64) {
	if h == nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return
	}
	if v < 0 {
		v = 0
	}
	h.mu.Lock()
	h.count++
	h.sum += v
	for i, bound := range h.bounds {
		if v <= bound {
			h.buckets[i]++
			break
		}
	}
	h.mu.Unlock()
}

// Snapshot returns cumulative bucket counts suitable for Prometheus le exposition.
func (h *Histogram) Snapshot() HistogramSnapshot {
	if h == nil {
		return HistogramSnapshot{}
	}
	h.mu.RLock()
	bounds := make([]float64, len(h.bounds))
	copy(bounds, h.bounds)
	cum := make([]uint64, len(h.bounds))
	var running uint64
	for i, c := range h.buckets {
		running += c
		cum[i] = running
	}
	count := h.count
	sum := h.sum
	h.mu.RUnlock()
	return HistogramSnapshot{
		Bounds:            bounds,
		CumulativeBuckets: cum,
		Count:             count,
		Sum:               sum,
	}
}

func escapePromLabelValue(s string) string {
	r := strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)
	return r.Replace(s)
}

func writePromMetricHeader(b *strings.Builder, name, metricType, help string) {
	fmt.Fprintf(b, "# HELP %s %s\n", name, help)
	fmt.Fprintf(b, "# TYPE %s %s\n", name, metricType)
}

func writePromHistogram(b *strings.Builder, name, help string, hs HistogramSnapshot) {
	writePromMetricHeader(b, name, "histogram", help)
	for i, bound := range hs.Bounds {
		fmt.Fprintf(b, "%s_bucket{le=\"%s\"} %d\n", name, strconv.FormatFloat(bound, 'g', -1, 64), hs.CumulativeBuckets[i])
	}
	fmt.Fprintf(b, "%s_bucket{le=\"+Inf\"} %d\n", name, hs.Count)
	fmt.Fprintf(b, "%s_sum %s\n", name, strconv.FormatFloat(hs.Sum, 'g', -1, 64))
	fmt.Fprintf(b, "%s_count %d\n", name, hs.Count)
}

func sortedKeys(m map[string]int64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// WritePrometheus encodes gateway, queue, streaming, retry, membership, and worker
// telemetry in Prometheus text exposition format (version 0.0.4).
func (m *MetricsCollector) WritePrometheus(w io.Writer, workers []WorkerSnapshot) error {
	snap := m.Snapshot()

	m.outcomesMu.RLock()
	outcomes := make(map[string]int64, len(m.outcomes))
	for k, v := range m.outcomes {
		outcomes[k] = v
	}
	m.outcomesMu.RUnlock()

	m.streamErrorsMu.RLock()
	streamErrors := make(map[string]int64, len(m.streamErrors))
	for k, v := range m.streamErrors {
		streamErrors[k] = v
	}
	m.streamErrorsMu.RUnlock()

	sortedWorkers := make([]WorkerSnapshot, len(workers))
	copy(sortedWorkers, workers)
	sort.Slice(sortedWorkers, func(i, j int) bool {
		return sortedWorkers[i].ID < sortedWorkers[j].ID
	})

	var b strings.Builder

	// Request counters and gauges.
	writePromMetricHeader(&b, "omniserve_requests_total", "counter", "Total requests accepted into the queue or dropped due to queue overflow.")
	fmt.Fprintf(&b, "omniserve_requests_total %d\n", snap.TotalRequests)

	writePromMetricHeader(&b, "omniserve_requests_successful_total", "counter", "Total enqueued requests that completed successfully.")
	fmt.Fprintf(&b, "omniserve_requests_successful_total %d\n", snap.SuccessfulRequests)

	writePromMetricHeader(&b, "omniserve_requests_dropped_total", "counter", "Total requests dropped due to queue overflow.")
	fmt.Fprintf(&b, "omniserve_requests_dropped_total %d\n", snap.DroppedRequests)

	writePromMetricHeader(&b, "omniserve_active_requests", "gauge", "Current number of active accepted requests.")
	fmt.Fprintf(&b, "omniserve_active_requests %d\n", snap.ActiveRequests)

	writePromMetricHeader(&b, "omniserve_tokens_total", "counter", "Total completion tokens generated.")
	fmt.Fprintf(&b, "omniserve_tokens_total %d\n", snap.TotalTokens)

	writePromMetricHeader(&b, "omniserve_request_outcomes_total", "counter", "Total chat completion requests by terminal outcome.")
	for _, outcome := range sortedKeys(outcomes) {
		fmt.Fprintf(&b, "omniserve_request_outcomes_total{outcome=\"%s\"} %d\n", escapePromLabelValue(outcome), outcomes[outcome])
	}

	// Latency and queue-wait histograms.
	writePromHistogram(&b, "omniserve_request_duration_seconds", "End-to-end chat completion request duration in seconds.", m.requestDuration.Snapshot())
	writePromHistogram(&b, "omniserve_ttft_seconds", "Time to first token in seconds.", m.ttftHist.Snapshot())
	writePromHistogram(&b, "omniserve_queue_wait_seconds", "Time spent waiting in the bounded scheduler queue in seconds.", m.queueWait.Snapshot())

	// Queue and dynamic batching.
	writePromMetricHeader(&b, "omniserve_queue_depth", "gauge", "Current number of requests waiting in the bounded queue.")
	fmt.Fprintf(&b, "omniserve_queue_depth %d\n", snap.QueueDepth)

	writePromMetricHeader(&b, "omniserve_queue_capacity", "gauge", "Configured maximum bounded queue capacity.")
	fmt.Fprintf(&b, "omniserve_queue_capacity %d\n", m.queueCapacity.Load())

	writePromMetricHeader(&b, "omniserve_batches_total", "counter", "Total dynamic batches dispatched.")
	fmt.Fprintf(&b, "omniserve_batches_total %d\n", snap.TotalBatches)

	writePromMetricHeader(&b, "omniserve_batch_size_bucket_total", "counter", "Total dispatched batches grouped by size bucket.")
	for _, bucket := range batchBucketOrder {
		fmt.Fprintf(&b, "omniserve_batch_size_bucket_total{bucket=\"%s\"} %d\n", bucket, snap.BatchSizeDist[bucket])
	}

	// Streaming.
	writePromMetricHeader(&b, "omniserve_active_streams", "gauge", "Current number of active SSE streaming responses.")
	fmt.Fprintf(&b, "omniserve_active_streams %d\n", m.activeStreams.Load())

	writePromMetricHeader(&b, "omniserve_stream_errors_total", "counter", "Total SSE streaming errors by reason.")
	for _, reason := range sortedKeys(streamErrors) {
		fmt.Fprintf(&b, "omniserve_stream_errors_total{reason=\"%s\"} %d\n", escapePromLabelValue(reason), streamErrors[reason])
	}

	// KV-cache affinity.
	writePromMetricHeader(&b, "omniserve_kv_cache_hits_total", "counter", "Total prefix-aware KV-cache affinity hits.")
	fmt.Fprintf(&b, "omniserve_kv_cache_hits_total %d\n", snap.KVCacheHits)

	writePromMetricHeader(&b, "omniserve_kv_cache_misses_total", "counter", "Total prefix-aware KV-cache affinity misses.")
	fmt.Fprintf(&b, "omniserve_kv_cache_misses_total %d\n", snap.KVCacheMisses)

	// Upstream attempts and retries.
	writePromMetricHeader(&b, "omniserve_upstream_attempts_total", "counter", "Total worker inference attempts executed.")
	fmt.Fprintf(&b, "omniserve_upstream_attempts_total %d\n", m.upstreamAttempts.Load())

	writePromMetricHeader(&b, "omniserve_retries_total", "counter", "Total upstream retry attempts scheduled.")
	fmt.Fprintf(&b, "omniserve_retries_total %d\n", m.retriesTotal.Load())

	writePromMetricHeader(&b, "omniserve_retry_budget_denied_total", "counter", "Total retries denied because the retry budget was exhausted.")
	fmt.Fprintf(&b, "omniserve_retry_budget_denied_total %d\n", m.retryBudgetDenied.Load())

	// Membership synchronization.
	writePromMetricHeader(&b, "omniserve_membership_last_revision", "gauge", "Last applied membership revision.")
	fmt.Fprintf(&b, "omniserve_membership_last_revision %d\n", m.membershipLastRevision.Load())

	writePromMetricHeader(&b, "omniserve_membership_sync_errors_total", "counter", "Total membership synchronization errors observed.")
	fmt.Fprintf(&b, "omniserve_membership_sync_errors_total %d\n", m.membershipSyncErrors.Load())

	writePromMetricHeader(&b, "omniserve_membership_epoch_resets_total", "counter", "Total membership baseline resets triggered by control-plane epoch changes.")
	fmt.Fprintf(&b, "omniserve_membership_epoch_resets_total %d\n", m.membershipEpochResets.Load())

	// Runtime memory summary (reusing Snapshot's single ReadMemStats call).
	writePromMetricHeader(&b, "omniserve_memory_alloc_mb", "gauge", "Current allocated heap memory in MiB.")
	fmt.Fprintf(&b, "omniserve_memory_alloc_mb %s\n", strconv.FormatFloat(snap.MemoryAllocMB, 'g', -1, 64))

	writePromMetricHeader(&b, "omniserve_heap_inuse_mb", "gauge", "Current heap in-use memory in MiB.")
	fmt.Fprintf(&b, "omniserve_heap_inuse_mb %s\n", strconv.FormatFloat(snap.HeapInuseMB, 'g', -1, 64))

	writePromMetricHeader(&b, "omniserve_gc_cycles_total", "counter", "Total completed Go garbage collection cycles.")
	fmt.Fprintf(&b, "omniserve_gc_cycles_total %d\n", snap.NumGC)

	// Per-worker gauges and counters.
	writePromMetricHeader(&b, "omniserve_worker_active_requests", "gauge", "Current active requests on each worker.")
	writePromMetricHeader(&b, "omniserve_worker_max_concurrent", "gauge", "Configured concurrency limit for each worker.")
	writePromMetricHeader(&b, "omniserve_worker_requests_total", "counter", "Total requests completed by each worker.")
	writePromMetricHeader(&b, "omniserve_worker_kv_cache_hits_total", "counter", "Total KV-cache affinity hits on each worker.")
	writePromMetricHeader(&b, "omniserve_worker_avg_latency_ms", "gauge", "Average execution latency in milliseconds per worker.")
	writePromMetricHeader(&b, "omniserve_worker_draining", "gauge", "1 if the worker is administratively draining, 0 otherwise.")
	writePromMetricHeader(&b, "omniserve_worker_circuit_tripped", "gauge", "1 if the worker circuit breaker is open (Dead), 0 otherwise.")
	writePromMetricHeader(&b, "omniserve_worker_state", "gauge", "1 for the worker's current circuit-breaker state, 0 otherwise.")

	for _, ws := range sortedWorkers {
		wid := escapePromLabelValue(ws.ID)
		draining := 0
		if ws.Draining {
			draining = 1
		}
		tripped := 0
		if ws.CircuitTripped {
			tripped = 1
		}
		fmt.Fprintf(&b, "omniserve_worker_active_requests{worker=\"%s\"} %d\n", wid, ws.ActiveRequests)
		fmt.Fprintf(&b, "omniserve_worker_max_concurrent{worker=\"%s\"} %d\n", wid, ws.MaxConcurrent)
		fmt.Fprintf(&b, "omniserve_worker_requests_total{worker=\"%s\"} %d\n", wid, ws.TotalRequests)
		fmt.Fprintf(&b, "omniserve_worker_kv_cache_hits_total{worker=\"%s\"} %d\n", wid, ws.KVCacheHits)
		fmt.Fprintf(&b, "omniserve_worker_avg_latency_ms{worker=\"%s\"} %s\n", wid, strconv.FormatFloat(ws.AverageLatencyMs, 'g', -1, 64))
		fmt.Fprintf(&b, "omniserve_worker_draining{worker=\"%s\"} %d\n", wid, draining)
		fmt.Fprintf(&b, "omniserve_worker_circuit_tripped{worker=\"%s\"} %d\n", wid, tripped)
		for _, state := range workerStateOrder {
			active := 0
			if ws.State == state {
				active = 1
			}
			fmt.Fprintf(&b, "omniserve_worker_state{worker=\"%s\",state=\"%s\"} %d\n", wid, state, active)
		}
	}

	_, err := io.WriteString(w, b.String())
	return err
}

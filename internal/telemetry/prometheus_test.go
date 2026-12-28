package telemetry

import (
	"bytes"
	"math"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestHistogramCumulativeAndEdgeValues(t *testing.T) {
	h := NewHistogram([]float64{0.1, 0.5, 1.0})
	h.Observe(math.NaN())
	h.Observe(math.Inf(1))
	h.Observe(math.Inf(-1))
	h.Observe(-0.2) // clamped to 0 -> <= 0.1
	h.Observe(0.1)  // boundary -> <= 0.1
	h.Observe(0.4)  // <= 0.5
	h.Observe(2.5)  // +Inf only

	snap := h.Snapshot()
	if snap.Count != 4 {
		t.Fatalf("expected count=4, got %d", snap.Count)
	}
	if math.Abs(snap.Sum-3.0) > 1e-9 {
		t.Fatalf("expected sum=3.0, got %v", snap.Sum)
	}
	wantCum := []uint64{2, 3, 3}
	for i, want := range wantCum {
		if snap.CumulativeBuckets[i] != want {
			t.Fatalf("bucket[%d]: got %d, want %d", i, snap.CumulativeBuckets[i], want)
		}
	}
}

func TestWritePrometheusFormattingAndEscaping(t *testing.T) {
	mc := NewMetricsCollector()
	mc.SetQueueCapacity(128)
	mc.IncQueueDepth()
	mc.ObserveQueueWait(12 * time.Millisecond)
	mc.ObserveRequestDuration(45 * time.Millisecond)
	mc.RecordTTFT(18 * time.Millisecond)
	mc.RecordBatch(8)
	mc.RecordKVCacheHit(true)
	mc.RecordRequestOutcome("success")
	mc.RecordStreamError("incomplete_upstream")
	mc.IncActiveStreams()
	mc.IncUpstreamAttempts()
	mc.IncRetries()
	mc.IncRetryBudgetDenied()
	mc.SetMembershipLastRevision(7)
	mc.IncMembershipSyncErrors()
	mc.IncMembershipEpochResets()

	workers := []WorkerSnapshot{
		{
			ID:               `Worker-"B"`,
			State:            "Dead",
			ActiveRequests:   0,
			MaxConcurrent:    32,
			TotalRequests:    5,
			KVCacheHits:      2,
			AverageLatencyMs: 22.5,
			CircuitTripped:   true,
			Draining:         true,
		},
		{
			ID:               "Worker-A",
			State:            "Healthy",
			ActiveRequests:   3,
			MaxConcurrent:    64,
			TotalRequests:    10,
			KVCacheHits:      6,
			AverageLatencyMs: 11.2,
			CircuitTripped:   false,
			Draining:         false,
		},
	}

	var buf bytes.Buffer
	if err := mc.WritePrometheus(&buf, workers); err != nil {
		t.Fatalf("WritePrometheus failed: %v", err)
	}
	out := buf.String()

	required := []string{
		"# TYPE omniserve_request_duration_seconds histogram",
		"# TYPE omniserve_ttft_seconds histogram",
		"# TYPE omniserve_queue_wait_seconds histogram",
		"omniserve_queue_capacity 128",
		"omniserve_queue_depth 1",
		"omniserve_active_streams 1",
		`omniserve_request_outcomes_total{outcome="success"} 1`,
		`omniserve_stream_errors_total{reason="incomplete_upstream"} 1`,
		`omniserve_batch_size_bucket_total{bucket="8-15"} 1`,
		"omniserve_upstream_attempts_total 1",
		"omniserve_retries_total 1",
		"omniserve_retry_budget_denied_total 1",
		"omniserve_membership_last_revision 7",
		"omniserve_membership_sync_errors_total 1",
		"omniserve_membership_epoch_resets_total 1",
		`omniserve_worker_max_concurrent{worker="Worker-A"} 64`,
		`omniserve_worker_state{worker="Worker-A",state="Healthy"} 1`,
		`omniserve_worker_state{worker="Worker-A",state="Dead"} 0`,
		`omniserve_worker_draining{worker="Worker-\"B\""} 1`,
		`omniserve_worker_circuit_tripped{worker="Worker-\"B\""} 1`,
		`omniserve_worker_state{worker="Worker-\"B\"",state="Dead"} 1`,
	}
	for _, want := range required {
		if !strings.Contains(out, want) {
			t.Errorf("missing expected Prometheus line %q\nfull output:\n%s", want, out)
		}
	}

	// Deterministic worker sorting: '"' (ASCII 34) sorts before 'A' (ASCII 65).
	if strings.Index(out, `worker="Worker-\"B\""`) > strings.Index(out, `worker="Worker-A"`) {
		t.Fatal("expected workers sorted lexicographically by ID in Prometheus output")
	}
}

func TestWritePrometheusConcurrent(t *testing.T) {
	mc := NewMetricsCollector()
	mc.SetQueueCapacity(64)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				mc.ObserveRequestDuration(time.Duration(j+1) * time.Millisecond)
				mc.ObserveQueueWait(time.Duration(j+1) * time.Microsecond)
				mc.RecordTTFT(time.Duration(j+1) * time.Millisecond)
				mc.RecordRequestOutcome("success")
				mc.RecordStreamError("write_failed")
				mc.IncActiveStreams()
				mc.DecActiveStreams()
				mc.IncUpstreamAttempts()
				mc.IncRetries()
				mc.IncRetryBudgetDenied()
				mc.SetMembershipLastRevision(uint64(j))
				mc.IncMembershipSyncErrors()
				mc.IncMembershipEpochResets()
			}
		}()
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var buf bytes.Buffer
			for j := 0; j < 50; j++ {
				buf.Reset()
				if err := mc.WritePrometheus(&buf, []WorkerSnapshot{{ID: "W1", State: "Healthy", MaxConcurrent: 8}}); err != nil {
					t.Errorf("WritePrometheus failed: %v", err)
				}
			}
		}()
	}
	wg.Wait()

	var buf bytes.Buffer
	if err := mc.WritePrometheus(&buf, nil); err != nil {
		t.Fatalf("final WritePrometheus failed: %v", err)
	}
	if !strings.Contains(buf.String(), "omniserve_active_streams 0") {
		t.Fatalf("expected active streams balanced to 0:\n%s", buf.String())
	}
	if !strings.Contains(buf.String(), "omniserve_upstream_attempts_total 400") {
		t.Fatalf("expected 400 upstream attempts:\n%s", buf.String())
	}
}

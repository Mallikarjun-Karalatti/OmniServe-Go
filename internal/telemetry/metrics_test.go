package telemetry

import (
	"math"
	"sync"
	"testing"
	"time"
)

func TestMetricsSnapshotAndUpdateRatesConcurrent(t *testing.T) {
	mc := NewMetricsCollector()

	const workers = 6
	const iters = 200
	var wg sync.WaitGroup

	// Snapshot readers.
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				snap := mc.Snapshot()
				if math.IsNaN(snap.CurrentQPS) || math.IsInf(snap.CurrentQPS, 0) || snap.CurrentQPS < 0 {
					t.Errorf("invalid CurrentQPS: %v", snap.CurrentQPS)
				}
				if math.IsNaN(snap.TokensPerSecond) || math.IsInf(snap.TokensPerSecond, 0) || snap.TokensPerSecond < 0 {
					t.Errorf("invalid TokensPerSecond: %v", snap.TokensPerSecond)
				}
			}
		}()
	}

	// Direct UpdateRates callers.
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				mc.UpdateRates()
			}
		}()
	}

	// Concurrent metric recorders.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				mc.IncActiveRequests()
				mc.AddTokens(3)
				mc.RecordTTFT(time.Duration(j+1) * time.Millisecond)
				mc.RecordBatch((j % 40) + 1)
				mc.RecordKVCacheHit(j%2 == 0)
				mc.DecActiveRequests(true)
			}
		}()
	}

	wg.Wait()

	snap := mc.Snapshot()
	if snap.ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0, got %d", snap.ActiveRequests)
	}
	if snap.TotalRequests != 4*iters {
		t.Fatalf("expected TotalRequests=%d, got %d", 4*iters, snap.TotalRequests)
	}
	if snap.TotalTokens != 4*iters*3 {
		t.Fatalf("expected TotalTokens=%d, got %d", 4*iters*3, snap.TotalTokens)
	}
}

func TestMetricsSnapshotReturnsConsistentRates(t *testing.T) {
	mc := NewMetricsCollector()

	// Verify initial rates are zero.
	initSnap := mc.Snapshot()
	if initSnap.CurrentQPS != 0 || initSnap.TokensPerSecond != 0 {
		t.Fatalf("expected initial rates (0, 0), got (%v, %v)", initSnap.CurrentQPS, initSnap.TokensPerSecond)
	}

	// Record a known 1:4 ratio of requests to tokens and backdate lastTick
	// deterministically so both rates compute from the exact same elapsed interval.
	for i := 0; i < 10; i++ {
		mc.IncActiveRequests()
		mc.DecActiveRequests(true)
	}
	mc.AddTokens(40)

	mc.rateMu.Lock()
	mc.lastTick = time.Now().Add(-1 * time.Second)
	mc.rateMu.Unlock()

	snap := mc.Snapshot()
	if snap.CurrentQPS <= 0 || snap.TokensPerSecond <= 0 {
		t.Fatalf("expected positive rates, got QPS=%v tok/s=%v", snap.CurrentQPS, snap.TokensPerSecond)
	}

	// Expected from a single tick with elapsed ≈ 1s: QPS ≈ 0.4*10 = 4, tok/s ≈ 0.4*40 = 16.
	if math.Abs(snap.CurrentQPS-4.0) > 0.25 {
		t.Fatalf("expected CurrentQPS ≈ 4.0, got %v", snap.CurrentQPS)
	}
	if math.Abs(snap.TokensPerSecond-16.0) > 1.0 {
		t.Fatalf("expected TokensPerSecond ≈ 16.0, got %v", snap.TokensPerSecond)
	}

	ratio := snap.TokensPerSecond / snap.CurrentQPS
	if math.Abs(ratio-4.0) > 0.05 {
		t.Fatalf("expected consistent tok/req ratio 4.0 from same tick, got %v (QPS=%v tok/s=%v)",
			ratio, snap.CurrentQPS, snap.TokensPerSecond)
	}
}

func TestMetricsUpdateRatesPreservesBehavior(t *testing.T) {
	mc := NewMetricsCollector()

	// Initial state.
	mc.rateMu.Lock()
	if mc.currentQPS != 0 || mc.currentTokSec != 0 {
		mc.rateMu.Unlock()
		t.Fatalf("expected zero initial rates, got (%v, %v)", mc.currentQPS, mc.currentTokSec)
	}
	mc.rateMu.Unlock()

	// Record one completed request and 5 tokens, then verify elapsed <= 0 (zero/negative) skips update.
	mc.IncActiveRequests()
	mc.DecActiveRequests(true)
	mc.AddTokens(5)

	mc.rateMu.Lock()
	mc.currentQPS = 10.0
	mc.currentTokSec = 50.0
	mc.lastTick = time.Now().Add(time.Second) // negative elapsed
	mc.rateMu.Unlock()

	mc.UpdateRates()
	mc.rateMu.Lock()
	if mc.currentQPS != 10.0 || mc.currentTokSec != 50.0 {
		mc.rateMu.Unlock()
		t.Fatalf("expected negative elapsed to skip update, got (%v, %v)", mc.currentQPS, mc.currentTokSec)
	}
	// Very small elapsed (10ms <= 50ms threshold) also skips update.
	mc.lastTick = time.Now().Add(-10 * time.Millisecond)
	mc.rateMu.Unlock()

	mc.UpdateRates()
	mc.rateMu.Lock()
	if mc.currentQPS != 10.0 || mc.currentTokSec != 50.0 {
		mc.rateMu.Unlock()
		t.Fatalf("expected elapsed<=0.05 to skip update, got (%v, %v)", mc.currentQPS, mc.currentTokSec)
	}

	// Deterministic elapsed = 1s with exact 0.6*old + 0.4*instant coefficients.
	mc.lastTick = time.Now().Add(-1 * time.Second)
	mc.lastReqCount = 0
	mc.lastTokCount = 0
	mc.rateMu.Unlock()

	// With reqDelta=1, tokDelta=5, elapsed≈1s:
	// QPS = 0.6*10 + 0.4*1 = 6.4
	// TokSec = 0.6*50 + 0.4*5 = 32.0
	mc.UpdateRates()

	mc.rateMu.Lock()
	gotQPS, gotTok := mc.currentQPS, mc.currentTokSec
	gotLastReq, gotLastTok := mc.lastReqCount, mc.lastTokCount
	mc.rateMu.Unlock()

	if math.Abs(gotQPS-6.4) > 0.05 {
		t.Fatalf("expected EMA QPS ≈ 6.4 (0.6*10 + 0.4*1), got %v", gotQPS)
	}
	if math.Abs(gotTok-32.0) > 0.25 {
		t.Fatalf("expected EMA TokensPerSecond ≈ 32.0 (0.6*50 + 0.4*5), got %v", gotTok)
	}
	if gotLastReq != 1 || gotLastTok != 5 {
		t.Fatalf("expected last counts (1, 5), got (%d, %d)", gotLastReq, gotLastTok)
	}

	// Verify exact 0.05s boundary via direct call with elapsed == 0 (just updated).
	mc.UpdateRates()
	mc.rateMu.Lock()
	if mc.currentQPS != gotQPS || mc.currentTokSec != gotTok {
		mc.rateMu.Unlock()
		t.Fatalf("expected immediate re-call (elapsed≈0) to skip update, got (%v, %v) vs (%v, %v)",
			mc.currentQPS, mc.currentTokSec, gotQPS, gotTok)
	}
	mc.rateMu.Unlock()
}

func TestMetricsTTFTRingBufferRetention(t *testing.T) {
	mc := NewMetricsCollector()
	// Record 1,000 high samples (500ms) followed by 1,000 low samples (10ms)
	// so the ring buffer must completely overwrite the earlier high samples.
	for i := 0; i < 1000; i++ {
		mc.RecordTTFT(500 * time.Millisecond)
	}
	for i := 0; i < 1000; i++ {
		mc.RecordTTFT(10 * time.Millisecond)
	}
	snap := mc.Snapshot()
	if snap.MedianTTFTMs != 10 || snap.P90TTFTMs != 10 || snap.P99TTFTMs != 10 || snap.AverageTTFTMs != 10 {
		t.Fatalf("expected retained window to be all 10ms, got median=%v p90=%v p99=%v avg=%v",
			snap.MedianTTFTMs, snap.P90TTFTMs, snap.P99TTFTMs, snap.AverageTTFTMs)
	}
	mc.ttftMu.RLock()
	if mc.ttftCount != 1000 || len(mc.ttftSamples) != 1000 {
		mc.ttftMu.RUnlock()
		t.Fatalf("expected fixed ring buffer count=1000 len=1000, got count=%d len=%d", mc.ttftCount, len(mc.ttftSamples))
	}
	mc.ttftMu.RUnlock()
}

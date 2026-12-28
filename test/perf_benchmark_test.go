package test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"

	"omniserve/internal/cluster"
	"omniserve/internal/proxy"
	"omniserve/internal/router"
	"omniserve/internal/scheduler"
	"omniserve/internal/telemetry"
)

func BenchmarkHashRingGetWorkerWithFilter(b *testing.B) {
	ring := router.NewHashRing(64)
	ring.AddWorker("Worker-1")
	ring.AddWorker("Worker-2")
	ring.AddWorker("Worker-3")

	const hash uint64 = 0x9e3779b97f4a7c15
	primary, err := ring.GetWorker(hash, nil)
	if err != nil {
		b.Fatalf("GetWorker failed: %v", err)
	}

	b.Run("HealthyPrimary", func(b *testing.B) {
		isHealthy := func(id string) bool { return true }
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := ring.GetWorker(hash, isHealthy); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Failover", func(b *testing.B) {
		isHealthy := func(id string) bool { return id != primary }
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := ring.GetWorker(hash, isHealthy); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkTTFTCollector(b *testing.B) {
	mc := telemetry.NewMetricsCollector()
	// Warm past the 1,000-sample retention window so steady-state eviction runs.
	for i := 0; i < 1200; i++ {
		mc.RecordTTFT(time.Duration(i%50+1) * time.Millisecond)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mc.RecordTTFT(time.Duration(i%50+1) * time.Millisecond)
	}
}

func BenchmarkWorkerKVCache(b *testing.B) {
	w := cluster.NewWorkerNode("Worker-Bench", "http://127.0.0.1:19999", 64, true)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := uint64(i%25000 + 1)
		if !w.CheckKVCache(key) {
			w.StoreKVCache(key)
		}
	}
	b.StopTimer()
	runtime.GC()
	runtime.ReadMemStats(&after)
	if after.HeapAlloc > before.HeapAlloc {
		b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/1024.0, "heap_delta_KiB")
	} else {
		b.ReportMetric(0, "heap_delta_KiB")
	}
}

func BenchmarkPutBufferOversized(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 128*1024)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf := proxy.GetBuffer()
		if i%16 == 0 {
			buf.Write(payload)
		} else {
			buf.WriteString("data: {\"ok\":true}\n\n")
		}
		proxy.PutBuffer(buf)
	}
}

func newBenchProxyHandler(b *testing.B) (*proxy.ProxyHandler, *http.ServeMux, func()) {
	b.Helper()
	ctx, cancel := context.WithCancel(context.Background())

	metrics := telemetry.NewMetricsCollector()
	ring := router.NewHashRing(64)
	reg := cluster.NewClusterRegistry(ring, metrics)
	reg.InitializeMockCluster(3)

	queue := scheduler.NewBoundedQueue(65536, metrics)
	batcher := scheduler.NewDynamicBatcher(
		queue,
		scheduler.BatchConfig{
			MaxBatchSize: 32,
			BatchTimeout: 2 * time.Millisecond,
		},
		reg.ExecuteBatch,
		metrics,
	)
	batcher.Start(ctx)

	handler := proxy.NewProxyHandler(queue, reg, metrics, batcher)
	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)

	cleanup := func() {
		cancel()
		queue.Close()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutCancel()
		_ = batcher.Shutdown(shutCtx)
		reg.Stop()
	}
	return handler, mux, cleanup
}

func BenchmarkProxyChatCompletionJSON(b *testing.B) {
	_, mux, cleanup := newBenchProxyHandler(b)
	defer cleanup()

	body := []byte(`{"model":"bench","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"}],"stream":false,"max_tokens":4}`)

	// Warmup + sanity check.
	warmReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
	warmRR := httptest.NewRecorder()
	mux.ServeHTTP(warmRR, warmReq)
	if warmRR.Code != http.StatusOK {
		b.Fatalf("warmup failed: code=%d body=%s", warmRR.Code, warmRR.Body.String())
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			b.Fatalf("request failed: code=%d", rr.Code)
		}
	}
}

func BenchmarkProxyChatCompletionSSE(b *testing.B) {
	_, mux, cleanup := newBenchProxyHandler(b)
	defer cleanup()

	body := []byte(`{"model":"bench","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"}],"stream":true,"max_tokens":4}`)

	warmReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
	warmRR := httptest.NewRecorder()
	mux.ServeHTTP(warmRR, warmReq)
	if warmRR.Code != http.StatusOK || !bytes.Contains(warmRR.Body.Bytes(), []byte("data: [DONE]")) {
		b.Fatalf("warmup failed: code=%d body=%s", warmRR.Code, warmRR.Body.String())
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
		rr := httptest.NewRecorder()
		mux.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			b.Fatalf("stream request failed: code=%d", rr.Code)
		}
	}
}

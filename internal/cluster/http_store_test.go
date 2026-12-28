package cluster

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"omniserve/internal/router"
	"omniserve/internal/telemetry"
)

func TestHTTPMembershipServerAndStoreCRUDAuthLimitsAndEncoding(t *testing.T) {
	srvLogic := NewHTTPMembershipServer(nil, WithAuthToken("secret-token"), WithMaxWatchers(1), WithKeepaliveInterval(20*time.Millisecond))
	srv := httptest.NewServer(srvLogic)
	defer srv.Close()

	// Missing or invalid bearer token rejected with 401 on RPC and watch endpoints.
	unauth := NewHTTPMembershipStore(srv.URL)
	if _, _, err := unauth.List(context.Background()); err == nil || !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("expected unauthorized on List without token, got %v", err)
	}
	if _, err := unauth.Watch(context.Background(), 0); err == nil || !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("expected unauthorized on Watch without token, got %v", err)
	}

	client := NewHTTPMembershipStore(srv.URL, WithClientAuthToken("secret-token"))

	// Special WorkerIDs preserved verbatim (spaces, percent, Unicode, escaped slash).
	specialIDs := []string{
		"Worker 1",
		"W%20literal",
		"工作节点-1",
		"rack/w1",
	}
	for _, id := range specialIDs {
		if _, err := client.Put(context.Background(), MemberRecord{
			ID:            id,
			URL:           "http://127.0.0.1:9001",
			MaxConcurrent: 8,
		}); err != nil {
			t.Fatalf("Put %q failed: %v", id, err)
		}
	}

	members, rev, epoch, err := client.ListWithEpoch(context.Background())
	if err != nil || epoch != srvLogic.Epoch() || rev != uint64(len(specialIDs)) {
		t.Fatalf("ListWithEpoch mismatch: rev=%d epoch=%q err=%v", rev, epoch, err)
	}
	gotIDs := make(map[string]bool, len(members))
	for _, m := range members {
		gotIDs[m.ID] = true
	}
	for _, id := range specialIDs {
		if !gotIDs[id] {
			t.Fatalf("expected verbatim ID %q in List, got %v", id, gotIDs)
		}
	}

	// Drain conflict returns 409 -> ErrWorkerDraining.
	rev, err = client.SetDraining(context.Background(), "Worker 1", true)
	if err != nil {
		t.Fatalf("SetDraining failed: %v", err)
	}
	if _, err := client.Put(context.Background(), MemberRecord{
		ID:            "Worker 1",
		URL:           "http://127.0.0.1:9999",
		MaxConcurrent: 8,
	}); !errors.Is(err, ErrWorkerDraining) {
		t.Fatalf("expected ErrWorkerDraining on replacing draining worker, got %v", err)
	}

	// Strict JSON decoding and body size limits.
	rawPut := func(body string) int {
		req, _ := http.NewRequest(http.MethodPut, srv.URL+"/v1/membership/members/bad", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer secret-token")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("raw PUT failed: %v", err)
		}
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	if code := rawPut(`{"url":"http://127.0.0.1:9001","unknown":true}`); code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown field, got %d", code)
	}
	if code := rawPut(`{"url":"http://127.0.0.1:9001"} trailing`); code != http.StatusBadRequest {
		t.Fatalf("expected 400 for trailing JSON, got %d", code)
	}
	if code := rawPut(fmt.Sprintf(`{"url":"http://127.0.0.1:9001","pad":"%s"}`, strings.Repeat("x", maxMembershipRequestBytes+10))); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d", code)
	}

	// Malformed escaped-slash paths with extra literal segments must be rejected.
	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPut, "/v1/membership/members/rack%2Fw1/extra", `{"url":"http://127.0.0.1:9001"}`},
		{http.MethodDelete, "/v1/membership/members/rack%2Fw1/extra", ""},
		{http.MethodPost, "/v1/membership/members/rack%2Fw1/extra/drain", `{"draining":true}`},
	} {
		req, _ := http.NewRequest(tc.method, srv.URL+tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer secret-token")
		if tc.body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", tc.method, tc.path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s %s: expected 404/400 for malformed extra segment, got %d", tc.method, tc.path, resp.StatusCode)
		}
	}

	// No HTTP /compact endpoint exposed.
	compactReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/membership/compact", nil)
	compactReq.Header.Set("Authorization", "Bearer secret-token")
	compactResp, err := http.DefaultClient.Do(compactReq)
	if err != nil {
		t.Fatalf("compact probe failed: %v", err)
	}
	_ = compactResp.Body.Close()
	if compactResp.StatusCode != http.StatusNotFound && compactResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected /compact not exposed, got status %d", compactResp.StatusCode)
	}

	// maxWatchers=1 enforced; keepalive comments are ignored as non-events.
	watchCtx, watchCancel := context.WithCancel(context.Background())
	ch, err := client.Watch(watchCtx, rev)
	if err != nil {
		t.Fatalf("first Watch failed: %v", err)
	}
	if _, err := client.Watch(context.Background(), rev); !errors.Is(err, ErrTooManyWatchers) {
		watchCancel()
		t.Fatalf("expected ErrTooManyWatchers, got %v", err)
	}

	// Keepalive must not produce events; real Delete must arrive cleanly.
	select {
	case ev, ok := <-ch:
		watchCancel()
		t.Fatalf("expected no event from keepalive, got ok=%v ev=%+v", ok, ev)
	case <-time.After(45 * time.Millisecond):
	}
	if _, err := client.Delete(context.Background(), "rack/w1"); err != nil {
		watchCancel()
		t.Fatalf("Delete escaped slash ID failed: %v", err)
	}
	select {
	case ev, ok := <-ch:
		if !ok || ev.Type != MembershipDelete || ev.Record.ID != "rack/w1" {
			watchCancel()
			t.Fatalf("expected delete event for rack/w1, got ok=%v ev=%+v", ok, ev)
		}
	case <-time.After(time.Second):
		watchCancel()
		t.Fatal("timed out waiting for delete event")
	}
	watchCancel()

	// Wait for watch channel close and server-side watcher release.
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected watch channel closed on cancel")
		}
	case <-time.After(time.Second):
		t.Fatal("watch channel did not close on cancel")
	}

	// Ensure the server handler's deferred activeWatchers decrement finishes
	// before issuing the compaction check under MaxWatchers(1).
	deadline := time.Now().Add(time.Second)
	for srvLogic.activeWatchers.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for server activeWatchers to reach 0, got %d", srvLogic.activeWatchers.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Compaction -> HTTP 410 -> ErrRevisionCompacted.
	srvLogic.Compact(rev)
	if _, err := client.Watch(context.Background(), 0); !errors.Is(err, ErrRevisionCompacted) {
		t.Fatalf("expected ErrRevisionCompacted on compacted since, got %v", err)
	}
}

func TestHTTPMembershipStoreEpochChangeAndRegistryRecovery(t *testing.T) {
	// First server reaches revision 5.
	srv1Logic := NewHTTPMembershipServer(nil)
	srv1 := httptest.NewServer(srv1Logic)
	client := NewHTTPMembershipStore(srv1.URL)
	for i := 1; i <= 5; i++ {
		_, err := client.Put(context.Background(), MemberRecord{
			ID:            fmt.Sprintf("Worker-%d", i),
			URL:           fmt.Sprintf("http://127.0.0.1:%d", 9000+i),
			MaxConcurrent: 8,
		})
		if err != nil {
			srv1.Close()
			t.Fatalf("Put Worker-%d failed: %v", i, err)
		}
	}

	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	reg.syncBackoffBase = 5 * time.Millisecond
	reg.syncBackoffMax = 20 * time.Millisecond
	if err := reg.StartMembershipSync(context.Background(), client); err != nil {
		srv1.Close()
		t.Fatalf("StartMembershipSync failed: %v", err)
	}
	defer reg.Stop()

	waitCond(t, 2*time.Second, func() bool {
		return reg.LastAppliedRevision() == 5 && len(reg.GetAllWorkers()) == 5
	}, "expected registry synced to srv1 rev 5")

	// Start a second server with a DIFFERENT epoch and lower revision (rev 1).
	srv2Logic := NewHTTPMembershipServer(nil)
	srv2 := httptest.NewServer(srv2Logic)
	defer srv2.Close()
	if _, err := srv2Logic.store.Put(context.Background(), MemberRecord{
		ID:            "Worker-New",
		URL:           "http://127.0.0.1:9500",
		MaxConcurrent: 16,
	}); err != nil {
		srv1.Close()
		t.Fatalf("srv2 Put failed: %v", err)
	}

	// Point client at the restarted server (simulating same listen address restart).
	reg.Stop()
	srv1.CloseClientConnections()
	srv1.Close()

	client.mu.Lock()
	client.baseURL = srv2.URL
	client.mu.Unlock()
	if _, err := client.Watch(context.Background(), 5); !errors.Is(err, ErrEpochChanged) {
		t.Fatalf("expected ErrEpochChanged when watching restarted server, got %v", err)
	}

	// Verify ApplyMembershipSnapshotForEpoch rejects ordinary same-epoch stale snapshot
	// but atomically resets when epoch changes.
	if err := reg.ApplyMembershipSnapshotForEpoch([]MemberRecord{
		{ID: "Stale", URL: "http://127.0.0.1:9999", MaxConcurrent: 8},
	}, 1, srv1Logic.Epoch()); err != nil {
		t.Fatalf("stale same-epoch snapshot returned error: %v", err)
	}
	if _, ok := reg.GetWorker("Stale"); ok || reg.LastAppliedRevision() != 5 {
		t.Fatal("same-epoch stale snapshot must NOT overwrite revision 5")
	}

	members2, rev2, epoch2, err := client.ListWithEpoch(context.Background())
	if err != nil {
		t.Fatalf("ListWithEpoch on srv2 failed: %v", err)
	}
	if err := reg.ApplyMembershipSnapshotForEpoch(members2, rev2, epoch2); err != nil {
		t.Fatalf("epoch-reset snapshot failed: %v", err)
	}
	if reg.LastAppliedRevision() != 1 || len(reg.GetAllWorkers()) != 1 {
		t.Fatalf("expected epoch reset to rev 1 with 1 worker, got rev=%d count=%d", reg.LastAppliedRevision(), len(reg.GetAllWorkers()))
	}
	if _, ok := reg.GetWorker("Worker-New"); !ok {
		t.Fatal("expected Worker-New after epoch reset")
	}
}

func TestHTTPMembershipStoreMutationsDoNotMaskEpochChange(t *testing.T) {
	srv1Logic := NewHTTPMembershipServer(nil)
	srv1 := httptest.NewServer(srv1Logic)
	defer srv1.Close()

	srv2Logic := NewHTTPMembershipServer(nil)
	srv2 := httptest.NewServer(srv2Logic)
	defer srv2.Close()

	var mu sync.RWMutex
	target := srv1.URL
	var holdList atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/membership/members" && r.Method == http.MethodGet && holdList.Load() {
			http.Error(w, "list paused", http.StatusServiceUnavailable)
			return
		}
		mu.RLock()
		dest := target
		mu.RUnlock()
		req, err := http.NewRequestWithContext(r.Context(), r.Method, dest+r.URL.RequestURI(), r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		if fl, ok := w.(http.Flusher); ok {
			buf := make([]byte, 4096)
			for {
				n, rErr := resp.Body.Read(buf)
				if n > 0 {
					_, _ = w.Write(buf[:n])
					fl.Flush()
				}
				if rErr != nil {
					return
				}
			}
		}
	}))
	defer proxy.Close()

	// Share ONE HTTPMembershipStore between registry sync and mutations.
	store := NewHTTPMembershipStore(proxy.URL)
	if _, err := store.Put(context.Background(), MemberRecord{ID: "Worker-1", URL: "http://127.0.0.1:9001", MaxConcurrent: 8}); err != nil {
		t.Fatalf("Put on srv1 failed: %v", err)
	}
	if _, err := store.Put(context.Background(), MemberRecord{ID: "Worker-2", URL: "http://127.0.0.1:9002", MaxConcurrent: 8}); err != nil {
		t.Fatalf("Put Worker-2 on srv1 failed: %v", err)
	}

	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	reg.syncBackoffBase = 5 * time.Millisecond
	reg.syncBackoffMax = 20 * time.Millisecond
	if err := reg.StartMembershipSync(context.Background(), store); err != nil {
		t.Fatalf("StartMembershipSync failed: %v", err)
	}
	defer reg.Stop()

	waitCond(t, 2*time.Second, func() bool {
		return reg.LastAppliedRevision() == 2 && len(reg.GetAllWorkers()) == 2
	}, "expected registry synced to srv1 rev 2")

	// Restart backend to srv2 (different epoch, lower revision). Hold List briefly
	// so the background sync loop cannot advance client.epoch via ListWithEpoch
	// before we assert all three mutation methods preserve the old epoch.
	holdList.Store(true)
	mu.Lock()
	target = srv2.URL
	mu.Unlock()
	srv1.CloseClientConnections()
	proxy.CloseClientConnections()
	_, _ = srv2Logic.store.Put(context.Background(), MemberRecord{ID: "Worker-Restarted", URL: "http://127.0.0.1:9500", MaxConcurrent: 8})

	// Mutations using the shared store must NOT overwrite the cached epoch before ListWithEpoch.
	if _, err := store.Put(context.Background(), MemberRecord{ID: "Worker-Mut", URL: "http://127.0.0.1:9501", MaxConcurrent: 8}); !errors.Is(err, ErrEpochChanged) {
		t.Fatalf("expected Put to return ErrEpochChanged after restart, got %v", err)
	}
	if _, err := store.SetDraining(context.Background(), "Worker-Restarted", true); !errors.Is(err, ErrEpochChanged) {
		t.Fatalf("expected SetDraining to return ErrEpochChanged after restart, got %v", err)
	}
	if _, err := store.Delete(context.Background(), "Worker-Mut"); !errors.Is(err, ErrEpochChanged) {
		t.Fatalf("expected Delete to return ErrEpochChanged after restart, got %v", err)
	}

	// Resume List: sync loop must detect the epoch change via ListWithEpoch and converge to srv2.
	holdList.Store(false)
	waitCond(t, 2*time.Second, func() bool {
		_, hasRestarted := reg.GetWorker("Worker-Restarted")
		_, hasOld := reg.GetWorker("Worker-1")
		return hasRestarted && !hasOld
	}, fmt.Sprintf("expected registry to detect epoch change and reconcile srv2 membership (rev=%d err=%v workers=%v)",
		reg.LastAppliedRevision(), reg.LastSyncError(), reg.GetAllWorkers()))
}

func TestHTTPMembershipStoreMalformedAndIncompleteSSE(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"malformed json", "data: {bad json\n\n"},
		{"incomplete event no blank line", "data: {\"type\":\"put\",\"revision\":1}\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.Header().Set(membershipEpochHeader, "ep-1")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			client := NewHTTPMembershipStore(srv.URL)
			ch, err := client.Watch(context.Background(), 0)
			if err != nil {
				t.Fatalf("Watch failed: %v", err)
			}
			select {
			case ev, ok := <-ch:
				if ok {
					t.Fatalf("expected channel closed without dispatching bad/incomplete event, got %+v", ev)
				}
			case <-time.After(time.Second):
				t.Fatal("Watch channel did not close on malformed/incomplete SSE")
			}
		})
	}
}

func TestHTTPMembershipStoreConcurrentWriters(t *testing.T) {
	srvLogic := NewHTTPMembershipServer(nil)
	srv := httptest.NewServer(srvLogic)
	defer srv.Close()

	client := NewHTTPMembershipStore(srv.URL)
	const n = 20
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(idx int) {
			defer wg.Done()
			_, err := client.Put(context.Background(), MemberRecord{
				ID:            fmt.Sprintf("Worker-%d", idx),
				URL:           fmt.Sprintf("http://127.0.0.1:%d", 9000+idx),
				MaxConcurrent: 8,
			})
			if err != nil {
				t.Errorf("concurrent Put %d failed: %v", idx, err)
			}
		}(i)
	}
	wg.Wait()

	members, rev, err := client.List(context.Background())
	if err != nil || rev != n || len(members) != n {
		t.Fatalf("expected rev=%d members=%d, got rev=%d members=%d err=%v", n, n, rev, len(members), err)
	}
}

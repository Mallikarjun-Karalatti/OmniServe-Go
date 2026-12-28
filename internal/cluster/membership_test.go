package cluster

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"omniserve/internal/router"
	"omniserve/internal/telemetry"
)

func waitCond(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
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

func TestMemoryMembershipStoreCRUDWatchAndCompaction(t *testing.T) {
	store := NewMemoryMembershipStore()

	// Invalid records rejected without advancing revision.
	if _, err := store.Put(context.Background(), MemberRecord{ID: " ", URL: "http://127.0.0.1:9001"}); !errors.Is(err, ErrInvalidWorker) {
		t.Fatalf("expected ErrInvalidWorker for blank ID, got %v", err)
	}
	if _, err := store.Put(context.Background(), MemberRecord{ID: "w1", URL: "ftp://bad"}); !errors.Is(err, ErrInvalidWorker) {
		t.Fatalf("expected ErrInvalidWorker for invalid URL, got %v", err)
	}
	if _, err := store.Put(context.Background(), MemberRecord{ID: "w1", URL: "http://127.0.0.1:9001", MaxConcurrent: -1}); !errors.Is(err, ErrInvalidWorker) {
		t.Fatalf("expected ErrInvalidWorker for negative MaxConcurrent, got %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	watchCh, err := store.Watch(ctx, 0)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	rev1, err := store.Put(context.Background(), MemberRecord{ID: "Worker-2", URL: "http://127.0.0.1:9002", MaxConcurrent: 8})
	if err != nil || rev1 != 1 {
		t.Fatalf("expected rev=1, got rev=%d err=%v", rev1, err)
	}
	rev2, err := store.Put(context.Background(), MemberRecord{ID: "Worker-1", URL: "http://127.0.0.1:9001", MaxConcurrent: 8})
	if err != nil || rev2 != 2 {
		t.Fatalf("expected rev=2, got rev=%d err=%v", rev2, err)
	}

	// List must be sorted deterministically by WorkerID.
	members, listRev, err := store.List(context.Background())
	if err != nil || listRev != 2 || len(members) != 2 || members[0].ID != "Worker-1" || members[1].ID != "Worker-2" {
		t.Fatalf("unexpected sorted List: rev=%d members=%+v err=%v", listRev, members, err)
	}

	// Drain prevents endpoint/capacity replacement under the same ID.
	rev3, err := store.SetDraining(context.Background(), "Worker-1", true)
	if err != nil || rev3 != 3 {
		t.Fatalf("SetDraining failed: rev=%d err=%v", rev3, err)
	}
	if _, err := store.Put(context.Background(), MemberRecord{ID: "Worker-1", URL: "http://127.0.0.1:9999", MaxConcurrent: 8}); !errors.Is(err, ErrWorkerDraining) {
		t.Fatalf("expected ErrWorkerDraining on URL change while draining, got %v", err)
	}
	if _, err := store.Put(context.Background(), MemberRecord{ID: "Worker-1", URL: "http://127.0.0.1:9001", MaxConcurrent: 16}); !errors.Is(err, ErrWorkerDraining) {
		t.Fatalf("expected ErrWorkerDraining on capacity change while draining, got %v", err)
	}
	// Updating only Draining is allowed.
	rev4, err := store.SetDraining(context.Background(), "Worker-1", false)
	if err != nil || rev4 != 4 {
		t.Fatalf("undrain failed: rev=%d err=%v", rev4, err)
	}

	rev5, err := store.Delete(context.Background(), "Worker-2")
	if err != nil || rev5 != 5 {
		t.Fatalf("Delete failed: rev=%d err=%v", rev5, err)
	}

	// Verify watcher observed all 5 monotonic events in order.
	wantRevs := []uint64{1, 2, 3, 4, 5}
	for _, want := range wantRevs {
		select {
		case ev, ok := <-watchCh:
			if !ok || ev.Revision != want {
				t.Fatalf("expected event rev=%d, got ok=%v ev=%+v", want, ok, ev)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for watch event rev=%d", want)
		}
	}

	// Compacting past rev 3 must cause Watch(since=1) to return ErrRevisionCompacted.
	store.Compact(3)
	if _, err := store.Watch(context.Background(), 1); !errors.Is(err, ErrRevisionCompacted) {
		t.Fatalf("expected ErrRevisionCompacted, got %v", err)
	}
	if ch, err := store.Watch(context.Background(), 3); err != nil {
		t.Fatalf("expected Watch from compacted watermark allowed, got %v", err)
	} else {
		ev := <-ch
		if ev.Revision != 4 {
			t.Fatalf("expected replay rev=4, got %+v", ev)
		}
	}
}

func TestApplyMembershipSnapshotDeterminismAndRuntimePreservation(t *testing.T) {
	// Two independent registries given the same snapshot in different slice orders
	// must produce identical HashRing placement.
	r1Ring := router.NewHashRing(32)
	r1 := NewClusterRegistry(r1Ring, telemetry.NewMetricsCollector())
	r2Ring := router.NewHashRing(32)
	r2 := NewClusterRegistry(r2Ring, telemetry.NewMetricsCollector())

	snapA := []MemberRecord{
		{ID: "Worker-C", URL: "http://127.0.0.1:9003", MaxConcurrent: 8},
		{ID: "Worker-A", URL: "http://127.0.0.1:9001", MaxConcurrent: 8},
		{ID: "Worker-B", URL: "http://127.0.0.1:9002", MaxConcurrent: 8},
	}
	snapB := []MemberRecord{
		{ID: "Worker-B", URL: "http://127.0.0.1:9002", MaxConcurrent: 8},
		{ID: "Worker-C", URL: "http://127.0.0.1:9003", MaxConcurrent: 8},
		{ID: "Worker-A", URL: "http://127.0.0.1:9001", MaxConcurrent: 8},
	}

	if err := r1.ApplyMembershipSnapshot(snapA, 10); err != nil {
		t.Fatalf("r1 snapshot failed: %v", err)
	}
	if err := r2.ApplyMembershipSnapshot(snapB, 10); err != nil {
		t.Fatalf("r2 snapshot failed: %v", err)
	}
	for i := uint64(0); i < 200; i++ {
		h := router.HashPrefix(fmt.Sprintf("tenant-%d", i))
		w1, err1 := r1.SelectWorker(h, "prefix-hash")
		w2, err2 := r2.SelectWorker(h, "prefix-hash")
		if err1 != nil || err2 != nil || w1.WorkerID != w2.WorkerID {
			t.Fatalf("hash %d mismatch: r1=%v(%v) r2=%v(%v)", h, w1, err1, w2, err2)
		}
	}

	// Capture runtime state on Worker-A, then apply a newer Draining=true event.
	// Pointer identity, breaker state, active requests, and KV cache must survive.
	wA, ok := r1.GetWorker("Worker-A")
	if !ok {
		t.Fatal("missing Worker-A")
	}
	wA.Breaker.RecordFailure()
	wA.Breaker.RecordFailure() // StateDegraded
	if !wA.TryIncActive() {
		t.Fatal("expected active slot")
	}
	defer wA.DecActiveWithOutcome(0, OutcomeCancelled)
	wA.StoreKVCache(12345)

	drainEv := MembershipEvent{
		Type:     MembershipPut,
		Revision: 11,
		Record:   MemberRecord{ID: "Worker-A", URL: "http://127.0.0.1:9001", MaxConcurrent: 8, Draining: true},
	}
	if err := r1.ApplyMembershipEvent(drainEv); err != nil {
		t.Fatalf("apply drain event failed: %v", err)
	}
	wAAfter, _ := r1.GetWorker("Worker-A")
	if wAAfter != wA {
		t.Fatal("expected exact WorkerNode pointer preserved when only Draining changed")
	}
	if !wAAfter.IsDraining() || wAAfter.Breaker.State() != StateDegraded || wAAfter.Snapshot().ActiveRequests != 1 || !wAAfter.CheckKVCache(12345) {
		t.Fatalf("local runtime state lost on Draining update: draining=%v state=%s active=%d kv=%v",
			wAAfter.IsDraining(), wAAfter.Breaker.State(), wAAfter.Snapshot().ActiveRequests, wAAfter.CheckKVCache(12345))
	}

	// Changing URL or MaxConcurrent while draining must be rejected without changing revision.
	badEv := MembershipEvent{
		Type:     MembershipPut,
		Revision: 12,
		Record:   MemberRecord{ID: "Worker-A", URL: "http://127.0.0.1:9999", MaxConcurrent: 8, Draining: false},
	}
	if err := r1.ApplyMembershipEvent(badEv); !errors.Is(err, ErrWorkerDraining) {
		t.Fatalf("expected ErrWorkerDraining on endpoint change while draining, got %v", err)
	}
	if r1.LastAppliedRevision() != 11 {
		t.Fatalf("expected revision unchanged (11) after rejected event, got %d", r1.LastAppliedRevision())
	}
	if !wA.IsDraining() {
		t.Fatal("rejected event must not clear local draining flag")
	}

	// Stale snapshot (rev 10 < 11) must be ignored and must not clear Worker-A draining.
	if err := r1.ApplyMembershipSnapshot(snapA, 10); err != nil {
		t.Fatalf("stale snapshot returned error: %v", err)
	}
	if r1.LastAppliedRevision() != 11 || !wA.IsDraining() {
		t.Fatalf("stale snapshot regressed state: rev=%d draining=%v", r1.LastAppliedRevision(), wA.IsDraining())
	}
}

func TestClusterRegistryConcurrentSnapshotAndEvents(t *testing.T) {
	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	var wg sync.WaitGroup
	start := make(chan struct{})

	// Concurrent snapshot/event writers.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			<-start
			for step := 1; step <= 40; step++ {
				rev := uint64(step*4 + gid)
				if step%2 == 0 {
					_ = reg.ApplyMembershipSnapshot([]MemberRecord{
						{ID: "Worker-1", URL: "http://127.0.0.1:9001", MaxConcurrent: 8},
						{ID: "Worker-2", URL: "http://127.0.0.1:9002", MaxConcurrent: 8},
					}, rev)
				} else {
					_ = reg.ApplyMembershipEvent(MembershipEvent{
						Type:     MembershipPut,
						Revision: rev,
						Record:   MemberRecord{ID: fmt.Sprintf("Worker-%d", (step%3)+1), URL: fmt.Sprintf("http://127.0.0.1:%d", 9001+step%3), MaxConcurrent: 8},
					})
				}
			}
		}(i)
	}

	// Concurrent readers inspecting membership consistency.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			<-start
			for step := 0; step < 80; step++ {
				all := reg.GetAllWorkers()
				seen := make(map[string]bool, len(all))
				for _, w := range all {
					if seen[w.WorkerID] {
						t.Errorf("duplicate worker %s observed during concurrent reconciliation", w.WorkerID)
					}
					seen[w.WorkerID] = true
				}
				_, _ = reg.SelectWorker(uint64(gid*100+step), "prefix-hash")
			}
		}(i)
	}

	close(start)
	wg.Wait()
}

type flakyMembershipStore struct {
	inner     *MemoryMembershipStore
	failList  atomic.Int64
	failWatch atomic.Int64
	blockCh   chan struct{}
}

func (f *flakyMembershipStore) Put(ctx context.Context, r MemberRecord) (uint64, error) {
	return f.inner.Put(ctx, r)
}
func (f *flakyMembershipStore) SetDraining(ctx context.Context, id string, d bool) (uint64, error) {
	return f.inner.SetDraining(ctx, id, d)
}
func (f *flakyMembershipStore) Delete(ctx context.Context, id string) (uint64, error) {
	return f.inner.Delete(ctx, id)
}
func (f *flakyMembershipStore) List(ctx context.Context) ([]MemberRecord, uint64, error) {
	if f.failList.Load() > 0 {
		f.failList.Add(-1)
		return nil, 0, errors.New("temporary list outage")
	}
	return f.inner.List(ctx)
}
func (f *flakyMembershipStore) Watch(ctx context.Context, since uint64) (<-chan MembershipEvent, error) {
	if f.blockCh != nil {
		ch := make(chan MembershipEvent)
		context.AfterFunc(ctx, func() { close(ch) })
		select {
		case f.blockCh <- struct{}{}:
		default:
		}
		return ch, nil
	}
	if f.failWatch.Load() > 0 {
		f.failWatch.Add(-1)
		return nil, errors.New("temporary watch disconnect")
	}
	return f.inner.Watch(ctx, since)
}

func TestClusterRegistryMembershipSyncReconnectCompactionAndStop(t *testing.T) {
	store := NewMemoryMembershipStore()
	_, _ = store.Put(context.Background(), MemberRecord{ID: "Worker-1", URL: "http://127.0.0.1:9001", MaxConcurrent: 8})

	flaky := &flakyMembershipStore{inner: store}
	flaky.failList.Store(1)
	flaky.failWatch.Store(1)

	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	reg.syncBackoffBase = 5 * time.Millisecond
	reg.syncBackoffMax = 20 * time.Millisecond
	reg.syncRandFloat = func() float64 { return 0.5 }

	if err := reg.StartMembershipSync(context.Background(), nil); !errors.Is(err, ErrNilMembershipStore) {
		t.Fatalf("expected ErrNilMembershipStore, got %v", err)
	}
	if err := reg.StartMembershipSync(context.Background(), flaky); err != nil {
		t.Fatalf("StartMembershipSync failed: %v", err)
	}
	if err := reg.StartMembershipSync(context.Background(), flaky); !errors.Is(err, ErrSyncAlreadyRunning) {
		t.Fatalf("expected ErrSyncAlreadyRunning, got %v", err)
	}

	// Converges after transient List and Watch failures.
	waitCond(t, time.Second, func() bool {
		_, ok := reg.GetWorker("Worker-1")
		return ok && reg.LastAppliedRevision() == 1
	}, "expected initial Worker-1 synced after transient errors")

	// Add Worker-2 and verify incremental convergence.
	_, _ = store.Put(context.Background(), MemberRecord{ID: "Worker-2", URL: "http://127.0.0.1:9002", MaxConcurrent: 8})
	waitCond(t, time.Second, func() bool {
		_, ok := reg.GetWorker("Worker-2")
		return ok && reg.LastAppliedRevision() == 2
	}, "expected Worker-2 synced via watch")

	// Trigger compaction: disconnect watch, compact store past reg's revision, add Worker-3.
	store.Compact(2)
	_, _ = store.Put(context.Background(), MemberRecord{ID: "Worker-3", URL: "http://127.0.0.1:9003", MaxConcurrent: 8})
	store.mu.Lock()
	for w := range store.watchers {
		store.closeWatcherLocked(w)
	}
	store.mu.Unlock()
	// Also rewind LastAppliedRevision artificially to force ErrRevisionCompacted path.
	reg.mu.Lock()
	reg.lastAppliedRevision = 1
	reg.mu.Unlock()
	store.Compact(2)
	waitCond(t, time.Second, func() bool {
		_, ok := reg.GetWorker("Worker-3")
		return ok && reg.LastAppliedRevision() == 3
	}, "expected Worker-3 recovered via List after compaction")

	// Stop is terminal and concurrent-safe.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reg.Stop()
		}()
	}
	wg.Wait()

	if err := reg.StartMembershipSync(context.Background(), flaky); !errors.Is(err, ErrRegistryStopped) {
		t.Fatalf("expected ErrRegistryStopped after Stop, got %v", err)
	}
}

func TestClusterRegistryStopPromptWhenWatchBlocked(t *testing.T) {
	entered := make(chan struct{}, 1)
	blocked := &flakyMembershipStore{
		inner:   NewMemoryMembershipStore(),
		blockCh: entered,
	}
	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	if err := reg.StartMembershipSync(context.Background(), blocked); err != nil {
		t.Fatalf("StartMembershipSync failed: %v", err)
	}

	select {
	case <-entered:
	case <-time.After(time.Second):
		reg.Stop()
		t.Fatal("blocked Watch never entered")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		reg.Stop()
	}()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Stop blocked on watch channel")
	}
}

type scriptedMembershipStore struct {
	mu         sync.Mutex
	members    []MemberRecord
	rev        uint64
	events     []MembershipEvent
	watchCalls atomic.Int64
}

func (s *scriptedMembershipStore) Put(context.Context, MemberRecord) (uint64, error) {
	return 0, errors.New("unused")
}
func (s *scriptedMembershipStore) SetDraining(context.Context, string, bool) (uint64, error) {
	return 0, errors.New("unused")
}
func (s *scriptedMembershipStore) Delete(context.Context, string) (uint64, error) {
	return 0, errors.New("unused")
}
func (s *scriptedMembershipStore) List(context.Context) ([]MemberRecord, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]MemberRecord, len(s.members))
	copy(out, s.members)
	return out, s.rev, nil
}
func (s *scriptedMembershipStore) Watch(ctx context.Context, since uint64) (<-chan MembershipEvent, error) {
	s.watchCalls.Add(1)
	s.mu.Lock()
	var backlog []MembershipEvent
	for _, ev := range s.events {
		if ev.Revision > since {
			backlog = append(backlog, ev)
		}
	}
	s.mu.Unlock()

	ch := make(chan MembershipEvent, len(backlog)+1)
	for _, ev := range backlog {
		ch <- ev
	}
	context.AfterFunc(ctx, func() { close(ch) })
	return ch, nil
}

func TestMembershipSyncFailedEventNotBypassedByLaterRevision(t *testing.T) {
	store := &scriptedMembershipStore{
		members: []MemberRecord{
			{ID: "Worker-1", URL: "http://127.0.0.1:9001", MaxConcurrent: 8, Revision: 1},
		},
		rev: 1,
		events: []MembershipEvent{
			{Type: MembershipPut, Revision: 2, Record: MemberRecord{ID: "Worker-1", URL: "http://127.0.0.1:9999", MaxConcurrent: 8, Revision: 2}},
			{Type: MembershipPut, Revision: 3, Record: MemberRecord{ID: "Worker-2", URL: "http://127.0.0.1:9002", MaxConcurrent: 8, Revision: 3}},
		},
	}

	// Pre-seed Worker-1 at rev 1 as draining so initial snapshot rev 1 is skipped
	// and Watch immediately delivers rev 2 (fails) followed by rev 3 (must wait).
	reg2 := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	reg2.syncBackoffBase = 5 * time.Millisecond
	reg2.syncBackoffMax = 20 * time.Millisecond
	reg2.syncRandFloat = func() float64 { return 0.5 }
	w1 := NewWorkerNode("Worker-1", "http://127.0.0.1:9001", 8, false)
	w1.SetDraining(true)
	reg2.RegisterWorker(w1)
	reg2.mu.Lock()
	reg2.lastAppliedRevision = 1
	reg2.mu.Unlock()

	if err := reg2.StartMembershipSync(context.Background(), store); err != nil {
		t.Fatalf("reg2 StartMembershipSync failed: %v", err)
	}
	defer reg2.Stop()

	waitCond(t, time.Second, func() bool {
		return errors.Is(reg2.LastSyncError(), ErrWorkerDraining)
	}, "expected LastSyncError to report ErrWorkerDraining")

	// Give sync loop multiple backoff retries while conflict remains active.
	waitCond(t, time.Second, func() bool {
		return store.watchCalls.Load() >= 3
	}, "expected repeated reconnect retries from rev 1")

	if reg2.LastAppliedRevision() != 1 {
		t.Fatalf("expected revision to remain 1 while rev 2 fails, got %d", reg2.LastAppliedRevision())
	}
	if _, ok := reg2.GetWorker("Worker-2"); ok {
		t.Fatal("rev 3 (Worker-2) must NOT be applied while rev 2 is blocked")
	}
	if got, _ := reg2.GetWorker("Worker-1"); got.URL != "http://127.0.0.1:9001" || !got.IsDraining() {
		t.Fatalf("expected original draining Worker-1 preserved, got %+v", got)
	}

	// Resolve local drain: next reconnect replays rev 2 then rev 3 in order.
	if err := reg2.SetWorkerDraining("Worker-1", false); err != nil {
		t.Fatalf("undrain Worker-1 failed: %v", err)
	}
	waitCond(t, time.Second, func() bool {
		return reg2.LastAppliedRevision() == 3 && reg2.LastSyncError() == nil
	}, "expected rev 2 and rev 3 applied cleanly after drain cleared")

	if got, ok := reg2.GetWorker("Worker-1"); !ok || got.URL != "http://127.0.0.1:9999" {
		t.Fatalf("expected Worker-1 updated to rev 2 URL, got ok=%v worker=%+v", ok, got)
	}
	if _, ok := reg2.GetWorker("Worker-2"); !ok {
		t.Fatal("expected Worker-2 present after rev 3")
	}
}

func TestMembershipSyncFailedSnapshotBlocksWatchAndExposesError(t *testing.T) {
	store := &scriptedMembershipStore{
		members: []MemberRecord{
			{ID: "Worker-Bad", URL: "ftp://invalid", MaxConcurrent: 8, Revision: 5},
		},
		rev: 5,
	}

	reg := NewClusterRegistry(router.NewHashRing(16), telemetry.NewMetricsCollector())
	reg.syncBackoffBase = 5 * time.Millisecond
	reg.syncBackoffMax = 20 * time.Millisecond
	reg.syncRandFloat = func() float64 { return 0.5 }

	if err := reg.StartMembershipSync(context.Background(), store); err != nil {
		t.Fatalf("StartMembershipSync failed: %v", err)
	}
	defer reg.Stop()

	waitCond(t, time.Second, func() bool {
		return errors.Is(reg.LastSyncError(), ErrInvalidWorker)
	}, "expected LastSyncError to expose ErrInvalidWorker for bad snapshot")

	if store.watchCalls.Load() != 0 {
		t.Fatalf("expected Watch never called after failed snapshot, got %d calls", store.watchCalls.Load())
	}
	if reg.LastAppliedRevision() != 0 {
		t.Fatalf("expected LastAppliedRevision=0 after failed snapshot, got %d", reg.LastAppliedRevision())
	}

	// Fix snapshot in store -> sync recovers, applies rev 6, clears error, and starts Watch.
	store.mu.Lock()
	store.members = []MemberRecord{
		{ID: "Worker-1", URL: "http://127.0.0.1:9001", MaxConcurrent: 8, Revision: 6},
	}
	store.rev = 6
	store.mu.Unlock()

	waitCond(t, time.Second, func() bool {
		_, ok := reg.GetWorker("Worker-1")
		return ok && reg.LastAppliedRevision() == 6 && reg.LastSyncError() == nil && store.watchCalls.Load() >= 1
	}, "expected recovery to valid rev 6 snapshot and Watch start")
}

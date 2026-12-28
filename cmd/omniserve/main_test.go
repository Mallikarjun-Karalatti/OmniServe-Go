package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"omniserve/internal/scheduler"
)

type fakeServerStopper struct {
	onShutdown func(ctx context.Context) error
	onClose    func() error
}

func (f *fakeServerStopper) Shutdown(ctx context.Context) error {
	if f.onShutdown != nil {
		return f.onShutdown(ctx)
	}
	return nil
}

func (f *fakeServerStopper) Close() error {
	if f.onClose != nil {
		return f.onClose()
	}
	return nil
}

type fakeBatcherStopper struct {
	onShutdown func(ctx context.Context) error
}

func (f *fakeBatcherStopper) Shutdown(ctx context.Context) error {
	if f.onShutdown != nil {
		return f.onShutdown(ctx)
	}
	return nil
}

type fakeClusterStopper struct {
	onStop func()
}

func (f *fakeClusterStopper) Stop() {
	if f.onStop != nil {
		f.onStop()
	}
}

type fakeQueueCloser struct {
	onClose func()
}

func (f *fakeQueueCloser) Close() {
	if f.onClose != nil {
		f.onClose()
	}
}

func TestNormalizeShutdownTimeout(t *testing.T) {
	if got := normalizeShutdownTimeout(0); got != defaultShutdownTimeout {
		t.Fatalf("expected %v for 0, got %v", defaultShutdownTimeout, got)
	}
	if got := normalizeShutdownTimeout(-3 * time.Second); got != defaultShutdownTimeout {
		t.Fatalf("expected %v for negative, got %v", defaultShutdownTimeout, got)
	}
	if got := normalizeShutdownTimeout(4 * time.Second); got != 4*time.Second {
		t.Fatalf("expected 4s, got %v", got)
	}
}

func TestNewHTTPServerDisablesWriteTimeoutAndUsesBaseContext(t *testing.T) {
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := newHTTPServer(":0", http.NewServeMux(), rootCtx)
	if srv.WriteTimeout != 0 {
		t.Fatalf("expected WriteTimeout=0 so active SSE streams are not truncated, got %v", srv.WriteTimeout)
	}
	if srv.ReadTimeout != 15*time.Second {
		t.Fatalf("expected ReadTimeout=15s, got %v", srv.ReadTimeout)
	}
	if srv.IdleTimeout != 120*time.Second {
		t.Fatalf("expected IdleTimeout=120s, got %v", srv.IdleTimeout)
	}
	if srv.BaseContext == nil {
		t.Fatal("expected BaseContext configured")
	}
	if got := srv.BaseContext(nil); got != rootCtx {
		t.Fatal("expected BaseContext to return rootCtx")
	}
}

func TestGracefulShutdownOrderingAndLateEnqueueRejected(t *testing.T) {
	var order []string
	var serverDeadline, batcherDeadline time.Time
	q := scheduler.NewBoundedQueue(8, nil)

	srv := &fakeServerStopper{
		onShutdown: func(ctx context.Context) error {
			order = append(order, "server.Shutdown")
			serverDeadline, _ = ctx.Deadline()
			return nil
		},
		onClose: func() error {
			order = append(order, "server.Close")
			return nil
		},
	}

	batcher := &fakeBatcherStopper{
		onShutdown: func(ctx context.Context) error {
			order = append(order, "batcher.Shutdown")
			batcherDeadline, _ = ctx.Deadline()
			// Queue must already be closed so late HTTP handlers cannot enqueue.
			if err := q.Push(&scheduler.Request{ID: "late"}); !errors.Is(err, scheduler.ErrQueueClosed) {
				t.Errorf("expected late Push to fail with ErrQueueClosed, got %v", err)
			}
			return nil
		},
	}

	reg := &fakeClusterStopper{
		onStop: func() { order = append(order, "registry.Stop") },
	}

	rootCtx, rootCancel := context.WithCancel(context.Background())
	wrappedRootCancel := func() {
		order = append(order, "rootCancel")
		rootCancel()
	}

	serverErr, batcherErr := gracefulShutdown(
		2*time.Second,
		srv,
		&fakeQueueCloser{onClose: func() {
			order = append(order, "queue.Close")
			q.Close()
		}},
		batcher,
		reg,
		wrappedRootCancel,
		func() { order = append(order, "signal.Stop") },
	)

	if serverErr != nil || batcherErr != nil {
		t.Fatalf("expected nil shutdown errors, got serverErr=%v batcherErr=%v", serverErr, batcherErr)
	}

	want := []string{"server.Shutdown", "queue.Close", "batcher.Shutdown", "registry.Stop", "rootCancel", "signal.Stop"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("unexpected shutdown order: got %v, want %v", order, want)
	}
	if !serverDeadline.Equal(batcherDeadline) {
		t.Fatalf("expected shared deadline across server and batcher shutdown, got server=%v batcher=%v",
			serverDeadline, batcherDeadline)
	}
	if rootCtx.Err() == nil {
		t.Fatal("expected rootCtx cancelled after shutdown")
	}
}

func TestGracefulShutdownServerTimeoutInvokesCloseAndSharesDeadline(t *testing.T) {
	var order []string
	var serverDeadline, batcherDeadline time.Time
	q := scheduler.NewBoundedQueue(4, nil)

	srv := &fakeServerStopper{
		onShutdown: func(ctx context.Context) error {
			order = append(order, "server.Shutdown")
			serverDeadline, _ = ctx.Deadline()
			return context.DeadlineExceeded
		},
		onClose: func() error {
			order = append(order, "server.Close")
			return nil
		},
	}

	batcher := &fakeBatcherStopper{
		onShutdown: func(ctx context.Context) error {
			order = append(order, "batcher.Shutdown")
			batcherDeadline, _ = ctx.Deadline()
			return context.DeadlineExceeded
		},
	}

	reg := &fakeClusterStopper{
		onStop: func() { order = append(order, "registry.Stop") },
	}

	serverErr, batcherErr := gracefulShutdown(
		500*time.Millisecond,
		srv,
		q,
		batcher,
		reg,
		func() { order = append(order, "rootCancel") },
		func() { order = append(order, "signal.Stop") },
	)

	if !errors.Is(serverErr, context.DeadlineExceeded) {
		t.Fatalf("expected server DeadlineExceeded, got %v", serverErr)
	}
	if !errors.Is(batcherErr, context.DeadlineExceeded) {
		t.Fatalf("expected batcher DeadlineExceeded, got %v", batcherErr)
	}

	want := []string{"server.Shutdown", "server.Close", "batcher.Shutdown", "registry.Stop", "rootCancel", "signal.Stop"}
	if !reflect.DeepEqual(order, want) {
		t.Fatalf("unexpected timeout shutdown order: got %v, want %v", order, want)
	}
	if !serverDeadline.Equal(batcherDeadline) {
		t.Fatalf("expected shared deadline after server timeout, got server=%v batcher=%v",
			serverDeadline, batcherDeadline)
	}
	if err := q.Push(&scheduler.Request{ID: "after-timeout"}); !errors.Is(err, scheduler.ErrQueueClosed) {
		t.Fatalf("expected queue closed after timeout shutdown, got %v", err)
	}
}

func TestParseWorkerURLs(t *testing.T) {
	urls, err := parseWorkerURLs("")
	if err != nil || urls != nil {
		t.Fatalf("expected nil,nil for empty input, got %v %v", urls, err)
	}

	urls, err = parseWorkerURLs(" http://worker-1:9001 , , http://worker-2:9002 ")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"http://worker-1:9001", "http://worker-2:9002"}
	if !reflect.DeepEqual(urls, want) {
		t.Fatalf("got %v, want %v", urls, want)
	}

	if _, err := parseWorkerURLs(" , , "); err == nil {
		t.Fatal("expected error for separator-only worker URLs")
	}
}

func TestValidateLoopbackAddr(t *testing.T) {
	valid := []string{"127.0.0.1:6060", "localhost:6060", "LOCALHOST:0", "[::1]:6060"}
	for _, addr := range valid {
		if err := validateLoopbackAddr(addr); err != nil {
			t.Errorf("expected %q to be valid loopback addr, got error: %v", addr, err)
		}
	}

	invalid := []string{"", ":6060", "0.0.0.0:6060", "[::]:6060", "192.168.1.10:6060", "example.com:6060", "127.0.0.1", "127.0.0.1:99999"}
	for _, addr := range invalid {
		if err := validateLoopbackAddr(addr); err == nil {
			t.Errorf("expected %q to be rejected as non-loopback or invalid", addr)
		}
	}
}

func TestNewPprofServerUsesDedicatedMux(t *testing.T) {
	srv, err := newPprofServer("127.0.0.1:0")
	if err != nil {
		t.Fatalf("newPprofServer failed: %v", err)
	}
	if srv.Handler == nil || srv.Handler == http.DefaultServeMux {
		t.Fatal("expected dedicated non-default mux for pprof server")
	}
	if _, err := newPprofServer("0.0.0.0:6060"); err == nil {
		t.Fatal("expected non-loopback pprof address to be rejected")
	}

	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/goroutine", "/debug/pprof/allocs", "/debug/pprof/block", "/debug/pprof/mutex", "/debug/pprof/threadcreate"} {
		rr := httptest.NewRecorder()
		srv.Handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
		if rr.Code != http.StatusOK {
			t.Errorf("GET %s: expected 200, got %d", path, rr.Code)
		}
	}
}

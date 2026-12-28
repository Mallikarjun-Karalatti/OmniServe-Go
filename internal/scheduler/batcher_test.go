package scheduler

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"omniserve/internal/telemetry"
)

func TestDynamicBatcherStopBeforeStartIsTerminal(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	var called atomic.Int64

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 4, BatchTimeout: 5 * time.Millisecond},
		func(ctx context.Context, batch []*Request) error {
			called.Add(int64(len(batch)))
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Stop()
	// Repeated Stop before Start must be a no-op.
	b.Stop()

	// Start after Stop must be a no-op because Stop is terminal.
	b.Start(context.Background())

	if err := q.Push(&Request{ID: "after-stop", ResponseChan: make(chan StreamChunk, 1)}); err != nil {
		t.Fatalf("unexpected push error: %v", err)
	}
	time.Sleep(25 * time.Millisecond)

	if got := called.Load(); got != 0 {
		t.Fatalf("expected handler not to run after terminal Stop, got %d items", got)
	}
	if q.Len() != 1 {
		t.Fatalf("expected item to remain queued, got len=%d", q.Len())
	}
}

func TestDynamicBatcherRestartAfterStopIsNoOp(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	var called atomic.Int64

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 4, BatchTimeout: 5 * time.Millisecond},
		func(ctx context.Context, batch []*Request) error {
			called.Add(int64(len(batch)))
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(context.Background())
	// Idempotent Start while already running.
	b.Start(context.Background())

	req1 := &Request{ID: "r1", ResponseChan: make(chan StreamChunk, 1)}
	if err := q.Push(req1); err != nil {
		t.Fatalf("push failed: %v", err)
	}
	<-req1.ResponseChan
	b.Stop()

	// Attempting to restart must do nothing.
	b.Start(context.Background())
	req2 := &Request{ID: "r2", ResponseChan: make(chan StreamChunk, 1)}
	if err := q.Push(req2); err != nil {
		t.Fatalf("push failed: %v", err)
	}
	time.Sleep(25 * time.Millisecond)

	if got := called.Load(); got != 1 {
		t.Fatalf("expected only 1 request processed before terminal Stop, got %d", got)
	}
	if q.Len() != 1 {
		t.Fatalf("expected r2 to stay in queue after restart attempt, got len=%d", q.Len())
	}
}

func TestDynamicBatcherMultipleConcurrentStopCallersWait(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	inHandler := make(chan struct{})
	releaseHandler := make(chan struct{})
	var handlerFinished atomic.Bool

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 1, BatchTimeout: 50 * time.Millisecond},
		func(ctx context.Context, batch []*Request) error {
			close(inHandler)
			<-releaseHandler
			handlerFinished.Store(true)
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(context.Background())
	if err := q.Push(&Request{ID: "slow", ResponseChan: make(chan StreamChunk, 1)}); err != nil {
		t.Fatalf("push failed: %v", err)
	}
	<-inHandler

	const stopCallers = 6
	returnedEarly := atomic.Bool{}
	var wg sync.WaitGroup
	wg.Add(stopCallers)
	for i := 0; i < stopCallers; i++ {
		go func() {
			defer wg.Done()
			b.Stop()
			if !handlerFinished.Load() {
				returnedEarly.Store(true)
			}
		}()
	}

	// Give all Stop callers time to enter Stop and block.
	time.Sleep(25 * time.Millisecond)
	close(releaseHandler)
	wg.Wait()

	if returnedEarly.Load() {
		t.Fatal("at least one Stop caller returned before the in-flight handler finished")
	}
}

func TestDynamicBatcherConcurrentStartStopRace(t *testing.T) {
	for i := 0; i < 100; i++ {
		q := NewBoundedQueue(16, nil)
		b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 4, BatchTimeout: 2 * time.Millisecond},
			func(ctx context.Context, batch []*Request) error {
				for _, req := range batch {
					req.CloseResponse()
				}
				return nil
			}, nil)

		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(2)
			go func() {
				defer wg.Done()
				b.Start(context.Background())
			}()
			go func() {
				defer wg.Done()
				b.Stop()
			}()
		}
		wg.Wait()
	}
}

func TestDynamicBatcherParentCancelDrainsWithLiveContext(t *testing.T) {
	q := NewBoundedQueue(32, nil)
	ctxKey := struct{ name string }{"trace"}
	parentCtx, parentCancel := context.WithCancel(context.WithValue(context.Background(), ctxKey, "ok"))

	var handlerStarted atomic.Bool
	blockFirst := make(chan struct{})
	releaseFirst := make(chan struct{})

	var mu sync.Mutex
	var batchSizes []int
	var seenCancelled atomic.Bool
	var seenBadValue atomic.Bool

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 4, BatchTimeout: 500 * time.Millisecond},
		func(ctx context.Context, batch []*Request) error {
			if ctx.Err() != nil {
				seenCancelled.Store(true)
			}
			if ctx.Value(ctxKey) != "ok" {
				seenBadValue.Store(true)
			}
			mu.Lock()
			batchSizes = append(batchSizes, len(batch))
			mu.Unlock()

			if handlerStarted.CompareAndSwap(false, true) {
				close(blockFirst)
				<-releaseFirst
			}

			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(parentCtx)

	// Push 4 items to trigger the first batch immediately (fills MaxBatchSize=4).
	reqs := make([]*Request, 0, 14)
	for i := 0; i < 4; i++ {
		r := &Request{ID: fmt.Sprintf("init-%d", i), ResponseChan: make(chan StreamChunk, 1)}
		reqs = append(reqs, r)
		_ = q.Push(r)
	}
	<-blockFirst

	// While first batch is blocked, enqueue 10 more items and cancel parentCtx.
	for i := 0; i < 10; i++ {
		r := &Request{ID: fmt.Sprintf("drain-%d", i), ResponseChan: make(chan StreamChunk, 1)}
		reqs = append(reqs, r)
		_ = q.Push(r)
	}
	parentCancel()

	// Release first batch and wait for full shutdown via Stop().
	time.Sleep(15 * time.Millisecond)
	close(releaseFirst)
	b.Stop()

	if seenCancelled.Load() {
		t.Fatal("handler observed a cancelled dispatch context during drain")
	}
	if seenBadValue.Load() {
		t.Fatal("handler did not inherit parent context values")
	}

	for _, r := range reqs {
		select {
		case _, ok := <-r.ResponseChan:
			if ok {
				t.Fatalf("expected closed ResponseChan for %s", r.ID)
			}
		default:
			t.Fatalf("request %s was not completed during drain", r.ID)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	total := 0
	for _, sz := range batchSizes {
		if sz > 4 {
			t.Fatalf("drained batch size %d exceeded MaxBatchSize 4", sz)
		}
		total += sz
	}
	if total != len(reqs) {
		t.Fatalf("expected %d total drained items, got %d (batches=%v)", len(reqs), total, batchSizes)
	}
}

func TestDynamicBatcherPartialBatchDispatchedLiveOnStop(t *testing.T) {
	q := NewBoundedQueue(16, nil)
	var ctxErr atomic.Value
	var gotItems atomic.Int64

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 10, BatchTimeout: 10 * time.Second},
		func(ctx context.Context, batch []*Request) error {
			if err := ctx.Err(); err != nil {
				ctxErr.Store(err)
			}
			gotItems.Add(int64(len(batch)))
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(context.Background())

	reqs := make([]*Request, 3)
	for i := range reqs {
		reqs[i] = &Request{ID: fmt.Sprintf("partial-%d", i), ResponseChan: make(chan StreamChunk, 1)}
		if err := q.Push(reqs[i]); err != nil {
			t.Fatalf("push failed: %v", err)
		}
	}

	// Wait briefly so runLoop is blocked mid-accumulation waiting for MaxBatchSize or timeout.
	time.Sleep(20 * time.Millisecond)
	b.Stop()

	if err := ctxErr.Load(); err != nil {
		t.Fatalf("partial batch executed with cancelled context: %v", err)
	}
	if got := gotItems.Load(); got != 3 {
		t.Fatalf("expected 3 partial items dispatched on Stop, got %d", got)
	}
	for _, r := range reqs {
		if _, ok := <-r.ResponseChan; ok {
			t.Fatalf("expected ResponseChan closed for %s", r.ID)
		}
	}
}

func TestDynamicBatcherHandlerErrorCompletesUncompletedRequests(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	sentinel := errors.New("backend boom")

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 3, BatchTimeout: 20 * time.Millisecond},
		func(ctx context.Context, batch []*Request) error {
			// Simulate partial batch completion: first request succeeds and closes via helper.
			batch[0].ResponseChan <- StreamChunk{ID: batch[0].ID, Content: "ok", IsLast: true}
			batch[0].CloseResponse()
			// Leave batch[1] and batch[2] open and return an error.
			return sentinel
		}, nil)

	b.Start(context.Background())

	r0 := &Request{ID: "r0", ResponseChan: make(chan StreamChunk, 2)}
	r1 := &Request{ID: "r1", ResponseChan: make(chan StreamChunk, 2)}
	r2 := &Request{ID: "r2", ResponseChan: make(chan StreamChunk, 2)}
	for _, r := range []*Request{r0, r1, r2} {
		_ = q.Push(r)
	}
	b.Stop()

	// r0 must have its success chunk and then be closed (no overwritten error).
	c0, ok := <-r0.ResponseChan
	if !ok || c0.Err != nil || c0.Content != "ok" {
		t.Fatalf("r0 unexpected first chunk: ok=%v chunk=%+v", ok, c0)
	}
	if _, ok := <-r0.ResponseChan; ok {
		t.Fatal("expected r0 ResponseChan to be closed")
	}

	// r1 and r2 must receive the terminal handler error and be closed.
	for _, r := range []*Request{r1, r2} {
		chunk, ok := <-r.ResponseChan
		if !ok || !chunk.IsLast || !errors.Is(chunk.Err, sentinel) {
			t.Fatalf("%s expected terminal error %v, got ok=%v chunk=%+v", r.ID, sentinel, ok, chunk)
		}
		if _, ok := <-r.ResponseChan; ok {
			t.Fatalf("expected %s ResponseChan to be closed", r.ID)
		}
	}
}

func TestDynamicBatcherNilHandlerCompletesAllRequests(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 2, BatchTimeout: 20 * time.Millisecond}, nil, nil)
	b.Start(context.Background())

	r1 := &Request{ID: "r1", ResponseChan: make(chan StreamChunk, 1)}
	r2 := &Request{ID: "r2", ResponseChan: make(chan StreamChunk, 1)}
	_ = q.Push(r1)
	_ = q.Push(r2)
	b.Stop()

	for _, r := range []*Request{r1, r2} {
		chunk, ok := <-r.ResponseChan
		if !ok || !chunk.IsLast || !errors.Is(chunk.Err, ErrNilBatchHandler) {
			t.Fatalf("%s expected ErrNilBatchHandler, got ok=%v chunk=%+v", r.ID, ok, chunk)
		}
		if _, ok := <-r.ResponseChan; ok {
			t.Fatalf("expected %s ResponseChan to be closed", r.ID)
		}
	}
}

func TestDynamicBatcherHandlerErrorFullResponseChanDoesNotDeadlock(t *testing.T) {
	q := NewBoundedQueue(4, nil)
	sentinel := errors.New("boom")

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 1, BatchTimeout: 10 * time.Millisecond},
		func(ctx context.Context, batch []*Request) error {
			// Fill the buffer so CompleteWithError cannot send the error chunk.
			batch[0].ResponseChan <- StreamChunk{ID: batch[0].ID, Content: "prefill"}
			return sentinel
		}, nil)

	b.Start(context.Background())
	req := &Request{
		ID:           "full-chan",
		ResponseChan: make(chan StreamChunk, 1),
		Context:      context.Background(),
	}
	_ = q.Push(req)

	done := make(chan struct{})
	go func() {
		b.Stop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Stop deadlocked while delivering error to full ResponseChan")
	}

	// Drain prefilled chunk and verify channel was still closed cleanly.
	if _, ok := <-req.ResponseChan; !ok {
		t.Fatal("expected prefilled chunk before close")
	}
	if _, ok := <-req.ResponseChan; ok {
		t.Fatal("expected ResponseChan to be closed even when buffer was full")
	}
}

func TestDynamicBatcherClientCancelDoesNotCancelBatchSiblings(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	clientCtx1, cancel1 := context.WithCancel(context.Background())
	clientCtx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	var batchCtxErr atomic.Value
	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 2, BatchTimeout: 50 * time.Millisecond},
		func(ctx context.Context, batch []*Request) error {
			if err := ctx.Err(); err != nil {
				batchCtxErr.Store(err)
			}
			for _, req := range batch {
				if req.Context.Err() == nil {
					req.ResponseChan <- StreamChunk{ID: req.ID, Content: "completed", IsLast: true}
				}
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(context.Background())

	r1 := &Request{ID: "cancelled", ResponseChan: make(chan StreamChunk, 1), Context: clientCtx1}
	r2 := &Request{ID: "live", ResponseChan: make(chan StreamChunk, 1), Context: clientCtx2}
	cancel1()
	_ = q.Push(r1)
	_ = q.Push(r2)
	b.Stop()

	if err := batchCtxErr.Load(); err != nil {
		t.Fatalf("client disconnect cancelled batch dispatch context: %v", err)
	}
	c2, ok := <-r2.ResponseChan
	if !ok || c2.Err != nil || c2.Content != "completed" {
		t.Fatalf("live sibling request did not complete normally: ok=%v chunk=%+v", ok, c2)
	}
}

func TestDynamicBatcherConcurrentConfigUpdates(t *testing.T) {
	q := NewBoundedQueue(512, nil)
	var processed atomic.Int64

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 4, BatchTimeout: 5 * time.Millisecond},
		func(ctx context.Context, batch []*Request) error {
			processed.Add(int64(len(batch)))
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(context.Background())

	stopCfg := make(chan struct{})
	var cfgWG sync.WaitGroup
	for g := 0; g < 3; g++ {
		cfgWG.Add(1)
		go func(id int) {
			defer cfgWG.Done()
			for i := 0; ; i++ {
				select {
				case <-stopCfg:
					return
				default:
					b.UpdateConfig(BatchConfig{
						MaxBatchSize: 1 + (i+id)%16,
						BatchTimeout: time.Duration(1+(i%5)) * time.Millisecond,
					})
				}
			}
		}(g)
	}

	const total = 200
	reqs := make([]*Request, total)
	for i := 0; i < total; i++ {
		reqs[i] = &Request{ID: fmt.Sprintf("cfg-%d", i), ResponseChan: make(chan StreamChunk, 1)}
		if err := q.Push(reqs[i]); err != nil {
			t.Fatalf("push %d failed: %v", i, err)
		}
	}

	close(stopCfg)
	cfgWG.Wait()
	b.Stop()

	if got := processed.Load(); got != total {
		t.Fatalf("expected %d processed requests, got %d", total, got)
	}
	for _, r := range reqs {
		if _, ok := <-r.ResponseChan; ok {
			t.Fatalf("expected %s closed", r.ID)
		}
	}
}

func TestRequestCompletionHelpersIdempotentAndNilSafe(t *testing.T) {
	var nilReq *Request
	if nilReq.CloseResponse() {
		t.Fatal("expected nil Request.CloseResponse to return false")
	}
	if nilReq.CompleteWithError(errors.New("err")) {
		t.Fatal("expected nil Request.CompleteWithError to return false")
	}

	emptyReq := &Request{ID: "no-chan"}
	if emptyReq.CloseResponse() {
		t.Fatal("expected nil ResponseChan CloseResponse to return false")
	}
	if emptyReq.CompleteWithError(errors.New("err")) {
		t.Fatal("expected nil ResponseChan CompleteWithError to return false")
	}

	r1 := &Request{ID: "close-first", ResponseChan: make(chan StreamChunk, 1)}
	if !r1.CloseResponse() {
		t.Fatal("expected first CloseResponse to return true")
	}
	if r1.CloseResponse() {
		t.Fatal("expected second CloseResponse to return false")
	}
	if r1.CompleteWithError(errors.New("late")) {
		t.Fatal("expected CompleteWithError after CloseResponse to return false")
	}

	sentinel := errors.New("fail")
	r2 := &Request{ID: "err-first", ResponseChan: make(chan StreamChunk, 1)}
	if !r2.CompleteWithError(sentinel) {
		t.Fatal("expected first CompleteWithError to return true")
	}
	if r2.CompleteWithError(errors.New("second")) {
		t.Fatal("expected second CompleteWithError to return false")
	}
	if r2.CloseResponse() {
		t.Fatal("expected CloseResponse after CompleteWithError to return false")
	}
	chunk, ok := <-r2.ResponseChan
	if !ok || !errors.Is(chunk.Err, sentinel) || !chunk.IsLast {
		t.Fatalf("unexpected chunk: ok=%v chunk=%+v", ok, chunk)
	}
	if _, ok := <-r2.ResponseChan; ok {
		t.Fatal("expected ResponseChan to be closed")
	}

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	r3 := &Request{ID: "ctx-cancelled", ResponseChan: make(chan StreamChunk, 1), Context: cancelledCtx}
	if !r3.CompleteWithError(sentinel) {
		t.Fatal("expected CompleteWithError with cancelled context to return true")
	}
	if _, ok := <-r3.ResponseChan; ok {
		t.Fatal("expected cancelled request to skip error chunk and close ResponseChan")
	}
}

func waitLoopDone(t *testing.T, b *DynamicBatcher, msg string) {
	t.Helper()
	loopDone := make(chan struct{})
	go func() {
		b.loopWG.Wait()
		close(loopDone)
	}()
	select {
	case <-loopDone:
	case <-time.After(time.Second):
		t.Fatal(msg)
	}
}

func TestDynamicBatcherQueueCloseIdleExitsPromptly(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 4, BatchTimeout: 10 * time.Second},
		func(ctx context.Context, batch []*Request) error {
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(context.Background())
	q.Close()

	// runLoop must observe the closed Notify channel and exit without Stop().
	waitLoopDone(t, b, "batcher loop did not exit promptly after empty queue Close")

	// Stop afterward must remain safe and idempotent, and Start must remain a no-op.
	b.Stop()
	b.Stop()
	b.Start(context.Background())
}

func TestDynamicBatcherQueueCloseWithPartialBatchDrainsAndExits(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	q := NewBoundedQueue(16, metrics)

	inHandler := make(chan struct{})
	releaseHandler := make(chan struct{})
	var handlerDone atomic.Bool
	var ctxErr atomic.Value
	var gotItems atomic.Int64

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 10, BatchTimeout: 10 * time.Second},
		func(ctx context.Context, batch []*Request) error {
			if err := ctx.Err(); err != nil {
				ctxErr.Store(err)
			}
			gotItems.Add(int64(len(batch)))
			close(inHandler)
			<-releaseHandler
			handlerDone.Store(true)
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, metrics)

	b.Start(context.Background())

	reqs := make([]*Request, 3)
	for i := range reqs {
		reqs[i] = &Request{ID: fmt.Sprintf("qc-partial-%d", i), ResponseChan: make(chan StreamChunk, 1)}
		if err := q.Push(reqs[i]); err != nil {
			t.Fatalf("push %d failed: %v", i, err)
		}
	}

	// Wait deterministically until runLoop has popped all 3 items into the partial batch.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if q.Len() == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if q.Len() != 0 {
		t.Fatalf("expected runLoop to pull partial batch items, remaining len=%d", q.Len())
	}

	// Close queue without calling Stop() first; batcher must dispatch partial batch and exit.
	q.Close()
	waitLoopDone(t, b, "batcher loop did not exit on queue Close with partial batch")

	select {
	case <-inHandler:
	case <-time.After(time.Second):
		close(releaseHandler)
		t.Fatal("partial batch was not dispatched after queue Close")
	}

	// Calling Stop() while drained handler is still running must wait until handler finishes.
	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		b.Stop()
	}()
	select {
	case <-stopDone:
		close(releaseHandler)
		t.Fatal("Stop returned while drained batch handler was still running")
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseHandler)
	select {
	case <-stopDone:
	case <-time.After(time.Second):
		t.Fatal("Stop did not return after drained batch handler finished")
	}

	if !handlerDone.Load() {
		t.Fatal("expected drained batch handler to finish before Stop returned")
	}
	if err := ctxErr.Load(); err != nil {
		t.Fatalf("partial batch ran with cancelled context: %v", err)
	}
	if got := gotItems.Load(); got != 3 {
		t.Fatalf("expected 3 partial items dispatched, got %d", got)
	}
	for _, r := range reqs {
		if _, ok := <-r.ResponseChan; ok {
			t.Fatalf("expected ResponseChan closed for %s", r.ID)
		}
	}
	if depth := metrics.Snapshot().QueueDepth; depth != 0 {
		t.Fatalf("expected QueueDepth=0, got %d", depth)
	}

	// Repeated Stop must remain idempotent.
	b.Stop()
}

func TestDynamicBatcherQueueCloseWithBufferedNotifyDrainsAll(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	q := NewBoundedQueue(32, metrics)

	blockFirst := make(chan struct{})
	releaseFirst := make(chan struct{})
	var firstOnce sync.Once
	var mu sync.Mutex
	var batchSizes []int
	var ctxErr atomic.Value

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 4, BatchTimeout: 10 * time.Second},
		func(ctx context.Context, batch []*Request) error {
			if err := ctx.Err(); err != nil {
				ctxErr.Store(err)
			}
			mu.Lock()
			batchSizes = append(batchSizes, len(batch))
			mu.Unlock()

			isFirst := false
			firstOnce.Do(func() {
				isFirst = true
				close(blockFirst)
			})
			if isFirst {
				<-releaseFirst
			}

			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, metrics)

	b.Start(context.Background())

	const initialCount = 4
	const extraCount = 7
	reqs := make([]*Request, 0, initialCount+extraCount)
	for i := 0; i < initialCount; i++ {
		r := &Request{ID: fmt.Sprintf("init-%d", i), ResponseChan: make(chan StreamChunk, 1)}
		reqs = append(reqs, r)
		if err := q.Push(r); err != nil {
			t.Fatalf("push init %d failed: %v", i, err)
		}
	}
	<-blockFirst

	// Enqueue extra items (leaving a buffered token in q.notifyCh) and close the queue.
	for i := 0; i < extraCount; i++ {
		r := &Request{ID: fmt.Sprintf("extra-%d", i), ResponseChan: make(chan StreamChunk, 1)}
		reqs = append(reqs, r)
		if err := q.Push(r); err != nil {
			t.Fatalf("push extra %d failed: %v", i, err)
		}
	}
	q.Close()

	// runLoop must consume the buffered notify, drain all remaining items in bounded batches, and exit.
	waitLoopDone(t, b, "batcher loop did not drain and exit after Close with buffered Notify")

	close(releaseFirst)
	b.Stop()
	b.Stop()

	if err := ctxErr.Load(); err != nil {
		t.Fatalf("drained batch ran with cancelled context: %v", err)
	}
	for _, r := range reqs {
		if _, ok := <-r.ResponseChan; ok {
			t.Fatalf("expected ResponseChan closed for %s", r.ID)
		}
	}
	if depth := metrics.Snapshot().QueueDepth; depth != 0 {
		t.Fatalf("expected QueueDepth=0, got %d", depth)
	}

	mu.Lock()
	defer mu.Unlock()
	total := 0
	for _, sz := range batchSizes {
		if sz > 4 {
			t.Fatalf("batch size %d exceeded MaxBatchSize 4", sz)
		}
		total += sz
	}
	if total != initialCount+extraCount {
		t.Fatalf("expected %d total processed requests, got %d (batches=%v)", initialCount+extraCount, total, batchSizes)
	}
}

func waitQueueEmpty(t *testing.T, q *BoundedQueue) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if q.Len() == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for queue to drain into batcher, len=%d", q.Len())
}

func TestDynamicBatcherClampsTimerToEarlierDeadline(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	dispatched := make(chan []*Request, 1)

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 10, BatchTimeout: 10 * time.Second},
		func(ctx context.Context, batch []*Request) error {
			cp := make([]*Request, len(batch))
			copy(cp, batch)
			dispatched <- cp
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(context.Background())
	defer b.Stop()

	// Push first request with no deadline so collection waits on BatchTimeout (10s).
	r1 := &Request{ID: "no-deadline", ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}
	if err := q.Push(r1); err != nil {
		t.Fatalf("push r1 failed: %v", err)
	}
	waitQueueEmpty(t, q)

	// Push a second request with a tight 50ms deadline after collection already started.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel2()
	r2 := &Request{ID: "tight-deadline", ResponseChan: make(chan StreamChunk, 1), Context: ctx2}
	if err := q.Push(r2); err != nil {
		t.Fatalf("push r2 failed: %v", err)
	}

	select {
	case batch := <-dispatched:
		if len(batch) != 2 {
			t.Fatalf("expected batch of 2 requests, got %d", len(batch))
		}
	case <-time.After(time.Second):
		t.Fatal("batcher did not clamp timer to newly arrived earlier deadline")
	}
}

func TestDynamicBatcherShortDeadlineDoesNotCancelSibling(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	dispatched := make(chan struct{})

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 10, BatchTimeout: 10 * time.Second},
		func(ctx context.Context, batch []*Request) error {
			defer close(dispatched)
			if ctx.Err() != nil {
				t.Errorf("batch dispatch context unexpectedly cancelled: %v", ctx.Err())
			}
			for _, req := range batch {
				if req.ID == "short" {
					// The clamped timer fires right around the deadline; wait briefly
					// if Go's timer woke a fraction of a millisecond early so we assert
					// the expired-vs-live sibling behavior deterministically.
					select {
					case <-req.Context.Done():
					case <-time.After(100 * time.Millisecond):
						t.Errorf("short request context did not expire")
					}
				}
				if req.Context.Err() == nil {
					req.ResponseChan <- StreamChunk{ID: req.ID, Content: "ok", IsLast: true}
				}
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(context.Background())
	defer b.Stop()

	shortCtx, cancelShort := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelShort()
	rShort := &Request{ID: "short", ResponseChan: make(chan StreamChunk, 1), Context: shortCtx}
	rLive := &Request{ID: "live", ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}

	if err := q.Push(rShort); err != nil {
		t.Fatalf("push rShort failed: %v", err)
	}
	if err := q.Push(rLive); err != nil {
		t.Fatalf("push rLive failed: %v", err)
	}

	select {
	case <-dispatched:
	case <-time.After(time.Second):
		t.Fatal("batch did not dispatch promptly on short deadline")
	}

	if _, ok := <-rShort.ResponseChan; ok {
		t.Fatal("expected short-deadline request ResponseChan closed")
	}
	cLive, ok := <-rLive.ResponseChan
	if !ok || cLive.Err != nil || cLive.Content != "ok" || !cLive.IsLast {
		t.Fatalf("expected live sibling to succeed, got ok=%v chunk=%+v", ok, cLive)
	}
}

func TestDynamicBatcherExpiredFirstReqDispatchesImmediately(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	dispatched := make(chan int, 1)

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 10, BatchTimeout: 10 * time.Second},
		func(ctx context.Context, batch []*Request) error {
			dispatched <- len(batch)
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	// Enqueue while live, cancel before batcher starts so runLoop pops an already-expired firstReq.
	reqCtx, cancel := context.WithCancel(context.Background())
	req := &Request{ID: "expired-first", ResponseChan: make(chan StreamChunk, 1), Context: reqCtx}
	if err := q.Push(req); err != nil {
		t.Fatalf("push failed: %v", err)
	}
	cancel()

	b.Start(context.Background())
	defer b.Stop()

	select {
	case sz := <-dispatched:
		if sz != 1 {
			t.Fatalf("expected batch size 1, got %d", sz)
		}
	case <-time.After(time.Second):
		t.Fatal("batcher did not dispatch already-expired request immediately")
	}
}

func TestDynamicBatcherBoundsInFlightBatchesAndPreservesQueueDepth(t *testing.T) {
	if def := DefaultBatchConfig(); def.MaxInFlightBatches != 4 {
		t.Fatalf("expected DefaultBatchConfig().MaxInFlightBatches=4, got %d", def.MaxInFlightBatches)
	}

	q := NewBoundedQueue(16, nil)
	started := make(chan struct{}, 16)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	var active atomic.Int64
	var maxActive atomic.Int64
	var completed atomic.Int64

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 1, BatchTimeout: 5 * time.Millisecond},
		func(ctx context.Context, batch []*Request) error {
			curr := active.Add(1)
			for {
				prev := maxActive.Load()
				if curr <= prev || maxActive.CompareAndSwap(prev, curr) {
					break
				}
			}
			started <- struct{}{}
			<-release
			active.Add(-1)
			completed.Add(int64(len(batch)))
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(context.Background())

	const total = 7
	for i := 0; i < total; i++ {
		if err := q.Push(&Request{ID: fmt.Sprintf("r-%d", i), ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}); err != nil {
			t.Fatalf("push %d failed: %v", i, err)
		}
	}

	for i := 0; i < 4; i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for batch %d to start", i+1)
		}
	}

	// Ensure no 5th batch starts while all 4 default slots are occupied and queue depth stays 3.
	select {
	case <-started:
		t.Fatal("batcher exceeded default MaxInFlightBatches=4")
	case <-time.After(30 * time.Millisecond):
	}
	if depth := q.Len(); depth != 3 {
		t.Fatalf("expected 3 requests to remain queued during saturation, got %d", depth)
	}
	if got := maxActive.Load(); got != 4 {
		t.Fatalf("expected maxActive=4, got %d", got)
	}

	close(release)
	b.Stop()

	if got := completed.Load(); got != total {
		t.Fatalf("expected %d completed requests, got %d", total, got)
	}
	if got := maxActive.Load(); got > 4 {
		t.Fatalf("expected maxActive<=4, got %d", got)
	}
	if q.Len() != 0 {
		t.Fatalf("expected empty queue after Stop, got %d", q.Len())
	}
}

func TestDynamicBatcherReleasesSlotOnAbnormalExit(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	var count atomic.Int64
	secondDone := make(chan struct{}, 1)

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 1, BatchTimeout: 5 * time.Millisecond, MaxInFlightBatches: 1},
		func(ctx context.Context, batch []*Request) error {
			n := count.Add(1)
			for _, req := range batch {
				req.CloseResponse()
			}
			if n == 1 {
				// Simulate abnormal goroutine termination that still runs defers (like panic unwind).
				runtime.Goexit()
			}
			secondDone <- struct{}{}
			return nil
		}, nil)

	b.Start(context.Background())
	defer b.Stop()

	if err := q.Push(&Request{ID: "exit-1", ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}); err != nil {
		t.Fatalf("push 1 failed: %v", err)
	}
	if err := q.Push(&Request{ID: "exit-2", ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}); err != nil {
		t.Fatalf("push 2 failed: %v", err)
	}

	select {
	case <-secondDone:
	case <-time.After(time.Second):
		t.Fatal("semaphore slot was not released after abnormal handler exit")
	}
}

func TestDynamicBatcherShutdownDrainsWithoutExceedingMaxInFlight(t *testing.T) {
	q := NewBoundedQueue(16, nil)
	started := make(chan struct{}, 16)
	release := make(chan struct{})
	var active atomic.Int64
	var maxActive atomic.Int64
	var completed atomic.Int64

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 1, BatchTimeout: 5 * time.Millisecond, MaxInFlightBatches: 2},
		func(ctx context.Context, batch []*Request) error {
			curr := active.Add(1)
			for {
				prev := maxActive.Load()
				if curr <= prev || maxActive.CompareAndSwap(prev, curr) {
					break
				}
			}
			started <- struct{}{}
			<-release
			active.Add(-1)
			completed.Add(int64(len(batch)))
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(context.Background())

	const total = 6
	for i := 0; i < total; i++ {
		if err := q.Push(&Request{ID: fmt.Sprintf("drain-%d", i), ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}); err != nil {
			t.Fatalf("push %d failed: %v", i, err)
		}
	}

	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for slot %d", i+1)
		}
	}

	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		b.Stop()
	}()

	select {
	case <-stopDone:
		t.Fatal("Stop returned while handlers were still blocked")
	case <-time.After(25 * time.Millisecond):
	}

	close(release)
	select {
	case <-stopDone:
	case <-time.After(time.Second):
		t.Fatal("Stop did not finish draining after handlers were released")
	}

	if got := completed.Load(); got != total {
		t.Fatalf("expected all %d requests drained, got %d", total, got)
	}
	if got := maxActive.Load(); got != 2 {
		t.Fatalf("expected maxActive=2 during drain, got %d", got)
	}
}

func TestDynamicBatcherShutdownBeforeStartAndNilContext(t *testing.T) {
	q := NewBoundedQueue(4, nil)
	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 2, BatchTimeout: 5 * time.Millisecond}, nil, nil)
	if err := b.Shutdown(nil); err != nil {
		t.Fatalf("expected nil on Shutdown before Start, got %v", err)
	}
	if err := b.Shutdown(context.Background()); err != nil {
		t.Fatalf("expected nil on repeated Shutdown, got %v", err)
	}
	b.Start(context.Background())
	if err := b.Shutdown(context.Background()); err != nil {
		t.Fatalf("expected nil on Shutdown after no-op Start, got %v", err)
	}
}

func TestDynamicBatcherShutdownDrainsWithinDeadline(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	q := NewBoundedQueue(16, metrics)
	var sawCancelled atomic.Bool
	var completed atomic.Int64

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 2, BatchTimeout: 50 * time.Millisecond, MaxInFlightBatches: 2},
		func(ctx context.Context, batch []*Request) error {
			if ctx.Err() != nil {
				sawCancelled.Store(true)
			}
			for _, req := range batch {
				completed.Add(1)
				metrics.DecActiveRequests(true)
				req.CloseResponse()
			}
			return nil
		}, metrics)

	b.Start(context.Background())
	for i := 0; i < 6; i++ {
		metrics.IncActiveRequests()
		if err := q.Push(&Request{ID: fmt.Sprintf("grace-%d", i), ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}); err != nil {
			t.Fatalf("push %d failed: %v", i, err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := b.Shutdown(ctx); err != nil {
		t.Fatalf("expected clean Shutdown within deadline, got %v", err)
	}
	if sawCancelled.Load() {
		t.Fatal("expected live dispatchCtx during graceful drain before deadline")
	}
	if got := completed.Load(); got != 6 {
		t.Fatalf("expected 6 completed requests, got %d", got)
	}
	if metrics.Snapshot().ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0, got %d", metrics.Snapshot().ActiveRequests)
	}
}

func TestDynamicBatcherShutdownDeadlineCancelsInFlight(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	q := NewBoundedQueue(8, metrics)
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 1, BatchTimeout: 5 * time.Millisecond, MaxInFlightBatches: 1},
		func(ctx context.Context, batch []*Request) error {
			started <- struct{}{}
			<-ctx.Done()
			cancelled <- struct{}{}
			for _, req := range batch {
				metrics.DecActiveRequests(false)
				req.CloseResponse()
			}
			return nil
		}, metrics)

	b.Start(context.Background())
	metrics.IncActiveRequests()
	req := &Request{ID: "inflight", ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}
	if err := q.Push(req); err != nil {
		t.Fatalf("push failed: %v", err)
	}

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("handler never started")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := b.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("in-flight handler did not observe dispatchCtx cancellation")
	}
	if _, ok := <-req.ResponseChan; ok {
		t.Fatal("expected ResponseChan closed after cancellation")
	}
	b.Stop()
	if metrics.Snapshot().ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0, got %d", metrics.Snapshot().ActiveRequests)
	}
}

func TestDynamicBatcherShutdownFullSemaphoreAndStuckHandlerCleansQueue(t *testing.T) {
	metrics := telemetry.NewMetricsCollector()
	q := NewBoundedQueue(16, metrics)
	stuckStarted := make(chan struct{}, 1)
	releaseStuck := make(chan struct{})
	defer func() {
		select {
		case <-releaseStuck:
		default:
			close(releaseStuck)
		}
	}()

	var callNum atomic.Int64
	cleaned := make(chan string, 8)
	var cleanedWithCancelled atomic.Int64

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 2, BatchTimeout: 5 * time.Millisecond, MaxInFlightBatches: 1},
		func(ctx context.Context, batch []*Request) error {
			if callNum.Add(1) == 1 {
				// First handler deliberately ignores ctx.Done() and holds the sole semaphore slot.
				stuckStarted <- struct{}{}
				<-releaseStuck
				for _, req := range batch {
					metrics.DecActiveRequests(false)
					req.CloseResponse()
				}
				return nil
			}
			// Subsequent cleanup batches must receive a cancelled dispatchCtx synchronously.
			if ctx.Err() != nil {
				cleanedWithCancelled.Add(int64(len(batch)))
			}
			for _, req := range batch {
				metrics.DecActiveRequests(false)
				req.CloseResponse()
				cleaned <- req.ID
			}
			return nil
		}, metrics)

	b.Start(context.Background())

	// Push first request to occupy the sole semaphore slot.
	metrics.IncActiveRequests()
	r0 := &Request{ID: "stuck-0", ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}
	if err := q.Push(r0); err != nil {
		t.Fatalf("push r0 failed: %v", err)
	}

	select {
	case <-stuckStarted:
	case <-time.After(time.Second):
		t.Fatal("stuck handler never started")
	}

	// Push 3 more requests that remain queued behind the full semaphore.
	queuedReqs := make([]*Request, 3)
	for i := range queuedReqs {
		metrics.IncActiveRequests()
		queuedReqs[i] = &Request{
			ID:           fmt.Sprintf("queued-%d", i+1),
			ResponseChan: make(chan StreamChunk, 1),
			Context:      context.Background(),
		}
		if err := q.Push(queuedReqs[i]); err != nil {
			t.Fatalf("push queued-%d failed: %v", i+1, err)
		}
	}

	// Shutdown must return promptly with DeadlineExceeded even though handler 1 ignores cancellation.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := b.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}

	// Remaining queued requests must still be cleaned up with cancelled ctx while handler 1 is stuck.
	for i := 0; i < len(queuedReqs); i++ {
		select {
		case <-cleaned:
		case <-time.After(time.Second):
			t.Fatalf("queued request %d was stranded behind full semaphore", i+1)
		}
	}
	if got := cleanedWithCancelled.Load(); got != int64(len(queuedReqs)) {
		t.Fatalf("expected %d queued items cleaned with cancelled ctx, got %d", len(queuedReqs), got)
	}
	for _, r := range queuedReqs {
		if _, ok := <-r.ResponseChan; ok {
			t.Fatalf("expected ResponseChan closed for %s", r.ID)
		}
	}

	// Release stuck handler and finish Stop cleanly.
	close(releaseStuck)
	b.Stop()
	if metrics.Snapshot().ActiveRequests != 0 {
		t.Fatalf("expected ActiveRequests=0 after full cleanup, got %d", metrics.Snapshot().ActiveRequests)
	}
	if q.Len() != 0 {
		t.Fatalf("expected empty queue, got %d", q.Len())
	}
}

func TestDynamicBatcherConcurrentShutdownAndStop(t *testing.T) {
	q := NewBoundedQueue(8, nil)
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	release := make(chan struct{})

	b := NewDynamicBatcher(q, BatchConfig{MaxBatchSize: 1, BatchTimeout: 5 * time.Millisecond, MaxInFlightBatches: 1},
		func(ctx context.Context, batch []*Request) error {
			started <- struct{}{}
			<-ctx.Done()
			cancelled <- struct{}{}
			<-release
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

	b.Start(context.Background())
	if err := q.Push(&Request{ID: "mixed", ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}); err != nil {
		t.Fatalf("push failed: %v", err)
	}

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("handler never started")
	}

	shortErr := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		defer cancel()
		shortErr <- b.Shutdown(ctx)
	}()

	stopDone := make(chan struct{})
	go func() {
		defer close(stopDone)
		b.Stop()
	}()

	longDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		longDone <- b.Shutdown(ctx)
	}()

	select {
	case err := <-shortErr:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected short Shutdown to return DeadlineExceeded, got %v", err)
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("short Shutdown did not return promptly")
	}

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("handler did not receive cancellation from short Shutdown")
	}

	// Stop and long Shutdown must remain blocked until handler actually exits.
	select {
	case <-stopDone:
		close(release)
		t.Fatal("Stop returned before handler finished")
	case <-time.After(20 * time.Millisecond):
	}

	close(release)
	select {
	case <-stopDone:
	case <-time.After(time.Second):
		t.Fatal("Stop did not return after handler exited")
	}
	select {
	case err := <-longDone:
		if err != nil {
			t.Fatalf("expected long Shutdown nil, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("long Shutdown did not return after handler exited")
	}
}

func TestDynamicBatcherDrainRemainingRechecksCancelAfterSemAcquire(t *testing.T) {
	t.Run("cancelled context with available semaphore cleans up synchronously without holding slot", func(t *testing.T) {
		q := NewBoundedQueue(4, nil)
		var b *DynamicBatcher
		var handled atomic.Int64
		var sawCancelled bool
		var slotLenDuringHandler int

		b = NewDynamicBatcher(q, BatchConfig{
			MaxBatchSize:       1,
			BatchTimeout:       5 * time.Millisecond,
			MaxInFlightBatches: 1,
		}, func(ctx context.Context, batch []*Request) error {
			handled.Add(int64(len(batch)))
			sawCancelled = ctx.Err() != nil
			slotLenDuringHandler = len(b.sem)
			for _, req := range batch {
				req.CloseResponse()
			}
			return nil
		}, nil)

		b.dispatchCtx, b.dispatchCancel = context.WithCancel(context.Background())
		b.dispatchCancel()

		req := &Request{ID: "precancelled", ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}
		if err := q.Push(req); err != nil {
			t.Fatalf("push failed: %v", err)
		}

		// Semaphore is free, but cancellation must still bypass async dispatch and
		// run synchronously with no slot held.
		b.drainRemaining()
		if handled.Load() != 1 || !sawCancelled {
			t.Fatalf("expected 1 cancelled synchronous cleanup, got handled=%d sawCancelled=%v", handled.Load(), sawCancelled)
		}
		if slotLenDuringHandler != 0 {
			t.Fatalf("expected len(sem)=0 during synchronous cleanup, got %d", slotLenDuringHandler)
		}
		if len(b.sem) != 0 {
			t.Fatalf("expected empty semaphore after drain, got %d", len(b.sem))
		}
		if _, ok := <-req.ResponseChan; ok {
			t.Fatal("expected ResponseChan closed")
		}
	})

	t.Run("concurrent semaphore release and cancel never leaks slot or drops request", func(t *testing.T) {
		// Repeat across many iterations so Go's pseudo-random select hits both cases
		// when b.sem availability and dispatchCtx cancellation become ready together.
		for iter := 0; iter < 100; iter++ {
			q := NewBoundedQueue(4, nil)
			var handled atomic.Int64
			b := NewDynamicBatcher(q, BatchConfig{
				MaxBatchSize:       1,
				BatchTimeout:       5 * time.Millisecond,
				MaxInFlightBatches: 1,
			}, func(ctx context.Context, batch []*Request) error {
				handled.Add(int64(len(batch)))
				for _, req := range batch {
					req.CloseResponse()
				}
				return nil
			}, nil)

			b.dispatchCtx, b.dispatchCancel = context.WithCancel(context.Background())
			req := &Request{ID: "race-req", ResponseChan: make(chan StreamChunk, 1), Context: context.Background()}
			if err := q.Push(req); err != nil {
				t.Fatalf("iter %d: push failed: %v", iter, err)
			}

			// Hold the sole semaphore slot so drainRemaining enters the select.
			b.sem <- struct{}{}
			drainDone := make(chan struct{})
			go func() {
				defer close(drainDone)
				b.drainRemaining()
			}()

			// Release the slot and cancel dispatchCtx together behind a barrier.
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				<-b.sem
			}()
			go func() {
				defer wg.Done()
				<-start
				b.dispatchCancel()
			}()
			close(start)

			select {
			case <-drainDone:
			case <-time.After(time.Second):
				t.Fatalf("iter %d: drainRemaining did not complete", iter)
			}
			wg.Wait()
			b.dispatchWG.Wait()

			if len(b.sem) != 0 {
				t.Fatalf("iter %d: expected semaphore empty after drain, got len=%d", iter, len(b.sem))
			}
			if handled.Load() != 1 {
				t.Fatalf("iter %d: expected request handled exactly once, got %d", iter, handled.Load())
			}
			if _, ok := <-req.ResponseChan; ok {
				t.Fatalf("iter %d: expected ResponseChan closed", iter)
			}
		}
	})
}

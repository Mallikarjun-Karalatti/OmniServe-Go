package scheduler

import (
	"context"
	"errors"
	"sync"
	"time"

	"omniserve/internal/telemetry"
)

// ErrNilBatchHandler is sent to queued requests if a DynamicBatcher runs with a nil handler.
var ErrNilBatchHandler = errors.New("batch handler is nil")

// defaultMaxInFlightBatches bounds concurrent batch handler executions so BoundedQueue
// continues applying backpressure when downstream workers are slow.
const defaultMaxInFlightBatches = 4

// BatchConfig defines the timing and sizing bounds for dynamic batching.
type BatchConfig struct {
	MaxBatchSize       int           // Maximum items in a batch (e.g., 16 or 32)
	BatchTimeout       time.Duration // Maximum wait time before dispatching (e.g., 8–15ms)
	MaxInFlightBatches int           // Maximum concurrently executing batch handlers (<= 0 defaults to 4; construction-time only)
}

// DefaultBatchConfig returns standard production defaults.
func DefaultBatchConfig() BatchConfig {
	return BatchConfig{
		MaxBatchSize:       16,
		BatchTimeout:       10 * time.Millisecond,
		MaxInFlightBatches: defaultMaxInFlightBatches,
	}
}

// BatchHandler defines the function signature called when a batch is ready.
//
// Ownership contract: a handler owns sending on each request's ResponseChan
// while running and must finish (or stop) any goroutines it spawns before
// returning. If a handler may return a non-nil error after completing a subset
// of requests in the batch, it must close those completed requests via
// Request.CloseResponse or Request.CompleteWithError rather than raw close.
// DynamicBatcher calls Request.CompleteWithError(err) for every request in the
// batch when handler returns a non-nil error (or is nil).
type BatchHandler func(ctx context.Context, batch []*Request) error

type batcherState int

const (
	stateIdle batcherState = iota
	stateRunning
	stateStopping
	stateStopped
)

// DynamicBatcher gathers incoming queued requests into time- and size-bounded batches.
// Stop is terminal: once stopped, Start is a no-op; create a new DynamicBatcher to restart.
type DynamicBatcher struct {
	queue   *BoundedQueue
	handler BatchHandler
	metrics *telemetry.MetricsCollector

	configMu sync.RWMutex
	config   BatchConfig

	slicePool sync.Pool
	sem       chan struct{} // Fixed-capacity semaphore bounding concurrent batch handler executions.

	lifecycleMu    sync.Mutex
	state          batcherState
	stopCh         chan struct{}
	doneCh         chan struct{}
	dispatchCtx    context.Context
	dispatchCancel context.CancelFunc

	loopWG     sync.WaitGroup
	dispatchWG sync.WaitGroup
}

// NewDynamicBatcher creates a continuous dynamic batcher with sync.Pool optimization.
func NewDynamicBatcher(
	queue *BoundedQueue,
	config BatchConfig,
	handler BatchHandler,
	metrics *telemetry.MetricsCollector,
) *DynamicBatcher {
	if config.MaxBatchSize <= 0 {
		config.MaxBatchSize = 16
	}
	if config.BatchTimeout <= 0 {
		config.BatchTimeout = 10 * time.Millisecond
	}
	if config.MaxInFlightBatches <= 0 {
		config.MaxInFlightBatches = defaultMaxInFlightBatches
	}

	b := &DynamicBatcher{
		queue:   queue,
		config:  config,
		handler: handler,
		metrics: metrics,
		sem:     make(chan struct{}, config.MaxInFlightBatches),
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
		state:   stateIdle,
	}

	// sync.Pool for zero-allocation batch slices
	b.slicePool = sync.Pool{
		New: func() any {
			slice := make([]*Request, 0, config.MaxBatchSize)
			return &slice
		},
	}

	return b
}

// Start launches the background batcher collection loop.
// Start is idempotent while running and a no-op after Stop has been called.
func (b *DynamicBatcher) Start(parentCtx context.Context) {
	if parentCtx == nil {
		parentCtx = context.Background()
	}

	b.lifecycleMu.Lock()
	if b.state != stateIdle {
		b.lifecycleMu.Unlock()
		return
	}

	// Handlers keep a live context (preserving values) while draining on shutdown
	// or parentCtx cancellation. Individual client disconnects cancel req.Context only.
	b.dispatchCtx, b.dispatchCancel = context.WithCancel(context.WithoutCancel(parentCtx))
	b.state = stateRunning
	b.loopWG.Add(1)
	b.lifecycleMu.Unlock()

	go b.runLoop(parentCtx)
}

// Stop gracefully and terminally stops the dynamic batcher, draining remaining
// queued items with a live dispatch context. Stop is safe for concurrent and
// repeated calls: every caller blocks until both the collection loop and all
// dispatched batch handlers have finished.
func (b *DynamicBatcher) Stop() {
	_ = b.Shutdown(context.Background())
}

// Shutdown gracefully and terminally stops the dynamic batcher, draining remaining
// queued items while keeping dispatchCtx live until ctx expires or shutdown finishes.
// If ctx expires before completion, dispatchCtx is cancelled immediately to abort
// in-flight handlers and unblock terminal cleanup of remaining queued requests, and
// Shutdown returns ctx.Err() without blocking on handlers that ignore cancellation.
//
// Shutdown is safe for concurrent and repeated calls (including mixed calls with Stop).
// A nil ctx is normalized to context.Background().
func (b *DynamicBatcher) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	b.lifecycleMu.Lock()
	var (
		done   chan struct{}
		cancel context.CancelFunc
	)
	switch b.state {
	case stateIdle:
		b.state = stateStopped
		close(b.stopCh)
		close(b.doneCh)
		b.lifecycleMu.Unlock()
		return nil
	case stateRunning:
		b.state = stateStopping
		close(b.stopCh)
		done = b.doneCh
		cancel = b.dispatchCancel
		go func() {
			// Enforce shutdown boundary: wait for collection loop exit before waiting on
			// dispatched handlers so no new dispatchWG.Add(1) can race with dispatchWG.Wait().
			b.loopWG.Wait()
			b.dispatchWG.Wait()

			if b.dispatchCancel != nil {
				b.dispatchCancel()
			}

			b.lifecycleMu.Lock()
			b.state = stateStopped
			close(b.doneCh)
			b.lifecycleMu.Unlock()
		}()
		b.lifecycleMu.Unlock()
	case stateStopping:
		done = b.doneCh
		cancel = b.dispatchCancel
		b.lifecycleMu.Unlock()
	case stateStopped:
		b.lifecycleMu.Unlock()
		return nil
	}

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		if cancel != nil {
			cancel()
		}
		return ctx.Err()
	}
}

// UpdateConfig safely hot-reloads batching parameters for subsequent collection cycles.
func (b *DynamicBatcher) UpdateConfig(cfg BatchConfig) {
	b.configMu.Lock()
	defer b.configMu.Unlock()
	if cfg.MaxBatchSize > 0 {
		b.config.MaxBatchSize = cfg.MaxBatchSize
	}
	if cfg.BatchTimeout > 0 {
		b.config.BatchTimeout = cfg.BatchTimeout
	}
}

func (b *DynamicBatcher) snapshotConfig() BatchConfig {
	b.configMu.RLock()
	defer b.configMu.RUnlock()
	return b.config
}

func requestDeadline(req *Request) (time.Time, bool) {
	if req == nil || req.Context == nil {
		return time.Time{}, false
	}
	return req.Context.Deadline()
}

func requestExpired(req *Request) bool {
	return req != nil && req.Context != nil && req.Context.Err() != nil
}

func effectiveBatchWait(now time.Time, batchTimeout time.Duration, earliest time.Time, hasDeadline bool) time.Duration {
	wait := batchTimeout
	if hasDeadline {
		rem := earliest.Sub(now)
		if rem <= 0 {
			return 0
		}
		if rem < wait {
			wait = rem
		}
	}
	if wait < 0 {
		return 0
	}
	return wait
}

func resetTimer(timer *time.Timer, d time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(d)
}

func (b *DynamicBatcher) acquireSlot(parentCtx context.Context) bool {
	select {
	case b.sem <- struct{}{}:
		return true
	case <-parentCtx.Done():
		return false
	case <-b.stopCh:
		return false
	}
}

func (b *DynamicBatcher) releaseSlot() {
	<-b.sem
}

// runLoop is the continuous collection and dispatch loop.
func (b *DynamicBatcher) runLoop(parentCtx context.Context) {
	defer b.loopWG.Done()

	for {
		select {
		case <-parentCtx.Done():
			b.drainRemaining()
			return
		case <-b.stopCh:
			b.drainRemaining()
			return
		default:
		}

		// Acquire a dispatch slot BEFORE popping from the queue so accepted requests
		// remain in BoundedQueue (preserving queue depth and 429 backpressure) while
		// downstream execution is saturated.
		if !b.acquireSlot(parentCtx) {
			b.drainRemaining()
			return
		}

		// Step 1: Wait for at least one item from the queue.
		firstReq := b.queue.PopNowait()
		if firstReq == nil {
			select {
			case <-parentCtx.Done():
				b.releaseSlot()
				b.drainRemaining()
				return
			case <-b.stopCh:
				b.releaseSlot()
				b.drainRemaining()
				return
			case _, ok := <-b.queue.Notify():
				if !ok {
					b.releaseSlot()
					b.drainRemaining()
					return
				}
				firstReq = b.queue.PopNowait()
				if firstReq == nil {
					b.releaseSlot()
					continue
				}
			}
		}

		// Step 2: Snapshot configuration once per collection cycle.
		cfg := b.snapshotConfig()

		// Step 3: Acquire a batch slice from sync.Pool.
		batchPtr := b.slicePool.Get().(*[]*Request)
		batch := (*batchPtr)[:0]
		batch = append(batch, firstReq)

		// If MaxBatchSize is 1 (immediate forwarding baseline), dispatch right away.
		if cfg.MaxBatchSize <= 1 {
			b.dispatchBatch(batch, batchPtr)
			continue
		}

		// Step 4: Accumulate up to cfg.MaxBatchSize or until cfg.BatchTimeout / earliest request deadline.
		earliest, hasDeadline := requestDeadline(firstReq)
		if requestExpired(firstReq) {
			b.dispatchBatch(batch, batchPtr)
			continue
		}

		now := time.Now()
		wait := effectiveBatchWait(now, cfg.BatchTimeout, earliest, hasDeadline)
		if wait == 0 {
			b.dispatchBatch(batch, batchPtr)
			continue
		}

		timer := time.NewTimer(wait)
		batchDeadline := now.Add(wait)
		shuttingDown := false
		doneCollecting := false

		for len(batch) < cfg.MaxBatchSize && !doneCollecting {
			deadlineTightened := false
			for len(batch) < cfg.MaxBatchSize {
				req := b.queue.PopNowait()
				if req == nil {
					break
				}
				batch = append(batch, req)
				if requestExpired(req) {
					doneCollecting = true
					break
				}
				if d, ok := requestDeadline(req); ok && (!hasDeadline || d.Before(earliest)) {
					earliest = d
					hasDeadline = true
					deadlineTightened = true
				}
			}

			if len(batch) >= cfg.MaxBatchSize || doneCollecting {
				break
			}

			if deadlineTightened {
				checkNow := time.Now()
				newWait := effectiveBatchWait(checkNow, cfg.BatchTimeout, earliest, hasDeadline)
				if newWait == 0 {
					doneCollecting = true
					break
				}
				candidate := checkNow.Add(newWait)
				if candidate.Before(batchDeadline) {
					resetTimer(timer, newWait)
					batchDeadline = candidate
				}
			}

			select {
			case <-parentCtx.Done():
				shuttingDown = true
				doneCollecting = true
			case <-b.stopCh:
				shuttingDown = true
				doneCollecting = true
			case <-timer.C:
				doneCollecting = true
			case _, ok := <-b.queue.Notify():
				if !ok {
					shuttingDown = true
					doneCollecting = true
					break
				}
				// More items arrived; loop to drain.
			}
		}

		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}

		// Step 5: Dispatch the collected (or partial) batch with the live dispatch context.
		b.dispatchBatch(batch, batchPtr)

		if shuttingDown {
			b.drainRemaining()
			return
		}
	}
}

// dispatchBatch emits the batch to the handler and recycles the slice back to sync.Pool.
// It takes ownership of one slot from b.sem and always releases it (including on panic).
// It must only be called from runLoop so dispatchWG.Add(1) always happens before
// loopWG.Wait() returns.
func (b *DynamicBatcher) dispatchBatch(batch []*Request, batchPtr *[]*Request) {
	if len(batch) == 0 {
		*batchPtr = batch[:0]
		b.slicePool.Put(batchPtr)
		b.releaseSlot()
		return
	}

	batchSize := len(batch)
	if b.metrics != nil {
		b.metrics.RecordBatch(batchSize)
	}

	ctx := b.dispatchCtx
	b.dispatchWG.Add(1)
	go func(items []*Request, ptr *[]*Request) {
		defer b.dispatchWG.Done()
		defer b.releaseSlot()
		b.invokeHandlerSync(ctx, items, ptr)
	}(batch, batchPtr)
}

func (b *DynamicBatcher) invokeHandlerSync(ctx context.Context, items []*Request, ptr *[]*Request) {
	defer func() {
		// Zero out references to avoid memory leaks before returning to pool.
		for i := range items {
			items[i] = nil
		}
		*ptr = items[:0]
		b.slicePool.Put(ptr)
	}()

	if b.handler == nil {
		for _, req := range items {
			req.CompleteWithError(ErrNilBatchHandler)
		}
		return
	}

	if err := b.handler(ctx, items); err != nil {
		for _, req := range items {
			req.CompleteWithError(err)
		}
	}
}

// drainRemaining flushes any requests still in the queue during shutdown,
// grouping them into batches up to the configured MaxBatchSize.
// During normal draining it respects MaxInFlightBatches via b.sem. If dispatchCtx
// is cancelled (shutdown deadline expired), it bypasses b.sem and invokes the
// handler synchronously so remaining queued requests receive terminal cleanup
// without spawning unbounded goroutines or stranding requests behind stuck handlers.
func (b *DynamicBatcher) drainRemaining() {
	cfg := b.snapshotConfig()
	maxSize := cfg.MaxBatchSize
	if maxSize <= 0 {
		maxSize = 16
	}

	dispatchCtx := b.dispatchCtx
	for {
		batchPtr := b.slicePool.Get().(*[]*Request)
		batch := (*batchPtr)[:0]

		for len(batch) < maxSize {
			req := b.queue.PopNowait()
			if req == nil {
				break
			}
			batch = append(batch, req)
		}

		if len(batch) == 0 {
			*batchPtr = batch[:0]
			b.slicePool.Put(batchPtr)
			return
		}

		if dispatchCtx.Err() != nil {
			b.invokeHandlerSync(dispatchCtx, batch, batchPtr)
			continue
		}

		select {
		case b.sem <- struct{}{}:
			// Re-check cancellation after winning the select: when both b.sem and
			// dispatchCtx.Done() are ready, Go chooses pseudo-randomly. Release the
			// acquired slot immediately and run synchronous cleanup instead of
			// spawning another async dispatch goroutine.
			if dispatchCtx.Err() != nil {
				b.releaseSlot()
				b.invokeHandlerSync(dispatchCtx, batch, batchPtr)
				continue
			}
			b.dispatchBatch(batch, batchPtr)
		case <-dispatchCtx.Done():
			b.invokeHandlerSync(dispatchCtx, batch, batchPtr)
		}
	}
}

package scheduler

import (
	"container/heap"
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	"omniserve/internal/telemetry"
)

var (
	// ErrQueueFull is returned when the bounded queue exceeds MaxQueueCapacity.
	ErrQueueFull = errors.New("queue capacity exceeded (429 Too Many Requests)")
	// ErrQueueClosed is returned when operations are attempted on a closed queue.
	ErrQueueClosed = errors.New("request queue closed")
)

// StreamChunk represents a streamed token or generation chunk.
type StreamChunk struct {
	ID          string        `json:"id"`
	Content     string        `json:"content"`
	IsLast      bool          `json:"is_last"`
	Err         error         `json:"error,omitempty"`
	TokenIndex  int           `json:"token_index"`
	WorkerID    string        `json:"worker_id,omitempty"`
	TTFT        time.Duration `json:"ttft,omitempty"`
	KVCacheHit  bool          `json:"kv_cache_hit,omitempty"`
	TotalTokens int           `json:"total_tokens,omitempty"`
}

// ChatMessage represents a single message in an OpenAI chat completion payload.
type ChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// Request holds all metadata for an inference job through OmniServe-Go.
type Request struct {
	ID                string
	Model             string
	Prompt            string
	RawPrompt         string
	Messages          []ChatMessage
	PrefixHash        uint64
	ResponseChan      chan StreamChunk
	Context           context.Context
	CancelFunc        context.CancelFunc
	Priority          int
	ArrivalTime       time.Time
	MaxTokens         int
	Temperature       float64
	Stream            bool
	PreferredWorkerID string
	WorkerID          string
	RoutingStrategy   string // "prefix-hash", "random", "round-robin"

	// Heap index for container/heap
	index int

	// Response channel completion guard. Producers adopting CloseResponse /
	// CompleteWithError establish single-owner terminal completion.
	respMu     sync.Mutex
	respClosed bool
}

// CloseResponse closes r.ResponseChan at most once. It returns true if this call
// closed the channel, or false if r or r.ResponseChan is nil or already closed.
//
// Ownership contract: callers that adopt CloseResponse or CompleteWithError must
// not close r.ResponseChan directly or send on it after returning ownership to
// DynamicBatcher.
func (r *Request) CloseResponse() bool {
	if r == nil || r.ResponseChan == nil {
		return false
	}
	r.respMu.Lock()
	defer r.respMu.Unlock()
	if r.respClosed {
		return false
	}
	close(r.ResponseChan)
	r.respClosed = true
	return true
}

// CompleteWithError delivers a terminal error chunk (when err != nil) and closes
// r.ResponseChan at most once. It returns true if this call completed the request,
// or false if r or r.ResponseChan is nil or already closed.
//
// Delivery never blocks indefinitely: if r.Context is already cancelled (best-effort
// check) or r.ResponseChan is full, the error chunk is skipped and the channel is
// still closed so waiting clients and shutdown never deadlock.
//
// Ownership contract: callers must finish all sends on r.ResponseChan before
// returning control to DynamicBatcher, and must use CloseResponse or
// CompleteWithError rather than raw close(r.ResponseChan) whenever a handler
// may return an error after partial completion.
func (r *Request) CompleteWithError(err error) bool {
	if r == nil || r.ResponseChan == nil {
		return false
	}
	r.respMu.Lock()
	defer r.respMu.Unlock()
	if r.respClosed {
		return false
	}

	closeResponse := func() {
		close(r.ResponseChan)
		r.respClosed = true
	}

	if err == nil {
		closeResponse()
		return true
	}

	// Best-effort cancellation check: cancellation may still race with the select below,
	// but completion never blocks indefinitely and closes ResponseChan exactly once.
	if r.Context != nil && r.Context.Err() != nil {
		closeResponse()
		return true
	}

	chunk := StreamChunk{
		ID:     r.ID,
		IsLast: true,
		Err:    err,
	}
	select {
	case r.ResponseChan <- chunk:
	default:
		// Do not block completion on a full channel.
	}
	closeResponse()
	return true
}

// priorityHeap implements container/heap.Interface for Request pointers.
type priorityHeap []*Request

func (h priorityHeap) Len() int { return len(h) }

func (h priorityHeap) Less(i, j int) bool {
	// Higher priority integer takes precedence
	if h[i].Priority != h[j].Priority {
		return h[i].Priority > h[j].Priority
	}
	// Tie-break with arrival time (FIFO)
	return h[i].ArrivalTime.Before(h[j].ArrivalTime)
}

func (h priorityHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *priorityHeap) Push(x any) {
	n := len(*h)
	item := x.(*Request)
	item.index = n
	*h = append(*h, item)
}

func (h *priorityHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*h = old[0 : n-1]
	return item
}

// queueWaiter represents a single goroutine blocked in Pop waiting for an item or close.
type queueWaiter struct {
	ch       chan struct{}
	signaled bool // guarded by BoundedQueue.mu
}

// BoundedQueue is a thread-safe, priority-ordered, bounded task queue.
type BoundedQueue struct {
	mu       sync.Mutex
	waiters  list.List // FIFO queue of *queueWaiter, guarded by mu
	notifyCh chan struct{}
	pq       priorityHeap
	capacity int
	closed   bool
	metrics  *telemetry.MetricsCollector
}

// NewBoundedQueue creates a new bounded queue with backpressure.
// Non-positive capacities are normalized to 1 to prevent panics and silent total rejection.
func NewBoundedQueue(capacity int, metrics *telemetry.MetricsCollector) *BoundedQueue {
	if capacity <= 0 {
		capacity = 1
	}
	bq := &BoundedQueue{
		capacity: capacity,
		pq:       make(priorityHeap, 0, capacity),
		notifyCh: make(chan struct{}, 1),
		metrics:  metrics,
	}
	heap.Init(&bq.pq)
	if metrics != nil {
		metrics.SetQueueCapacity(capacity)
	}
	return bq
}

// Push enqueues a request. If the queue is at capacity, it drops the request immediately
// and returns ErrQueueFull for HTTP 429 Too Many Requests.
func (q *BoundedQueue) Push(req *Request) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return ErrQueueClosed
	}

	if req != nil && req.Context != nil {
		if err := req.Context.Err(); err != nil {
			return err
		}
	}

	if q.pq.Len() >= q.capacity {
		if q.metrics != nil {
			q.metrics.IncDroppedRequests()
		}
		return ErrQueueFull
	}

	if req.ArrivalTime.IsZero() {
		req.ArrivalTime = time.Now()
	}

	heap.Push(&q.pq, req)

	if q.metrics != nil {
		q.metrics.IncQueueDepth()
	}

	q.signalOneLocked()

	select {
	case q.notifyCh <- struct{}{}:
	default:
	}
	return nil
}

// Notify returns a channel that signals when items are pushed to the queue.
// The channel is closed when Close is called.
func (q *BoundedQueue) Notify() <-chan struct{} {
	return q.notifyCh
}

// Pop extracts the highest priority request. If queue is empty, it blocks until an item arrives,
// the context expires, or the queue is closed. It spawns no background goroutines.
func (q *BoundedQueue) Pop(ctx context.Context) (*Request, error) {
	for {
		q.mu.Lock()
		if err := ctx.Err(); err != nil {
			if q.pq.Len() > 0 {
				q.signalOneLocked()
			}
			q.mu.Unlock()
			return nil, err
		}

		if q.pq.Len() > 0 {
			item := heap.Pop(&q.pq).(*Request)
			m := q.metrics
			if m != nil {
				m.DecQueueDepth()
			}
			q.mu.Unlock()
			if m != nil && !item.ArrivalTime.IsZero() {
				m.ObserveQueueWait(time.Since(item.ArrivalTime))
			}
			return item, nil
		}

		if q.closed {
			q.mu.Unlock()
			return nil, ErrQueueClosed
		}

		w := &queueWaiter{ch: make(chan struct{})}
		elem := q.waiters.PushBack(w)
		q.mu.Unlock()

		select {
		case <-w.ch:
			// Woken by Push or Close; re-check queue state under lock.
		case <-ctx.Done():
			q.mu.Lock()
			if !w.signaled {
				q.waiters.Remove(elem)
			} else if q.pq.Len() > 0 {
				// A Push handed us a wake-up as ctx expired; pass it to the next waiter.
				q.signalOneLocked()
			}
			q.mu.Unlock()
			return nil, ctx.Err()
		}
	}
}

// PopNowait tries to pop immediately without blocking.
// After Close, it continues draining remaining items in priority/FIFO order
// and returns nil only when the queue is empty.
func (q *BoundedQueue) PopNowait() *Request {
	q.mu.Lock()
	if q.pq.Len() == 0 {
		q.mu.Unlock()
		return nil
	}

	item := heap.Pop(&q.pq).(*Request)
	m := q.metrics
	if m != nil {
		m.DecQueueDepth()
	}
	q.mu.Unlock()
	if m != nil && !item.ArrivalTime.IsZero() {
		m.ObserveQueueWait(time.Since(item.ArrivalTime))
	}
	return item
}

// Len returns the current queue length.
func (q *BoundedQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.pq.Len()
}

// Capacity returns the maximum queue capacity.
func (q *BoundedQueue) Capacity() int {
	return q.capacity
}

// Close closes the queue, wakes up all blocked Pop waiters, and closes Notify.
// Close is idempotent and safe for concurrent calls.
func (q *BoundedQueue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	q.broadcastLocked()
	close(q.notifyCh)
}

// signalOneLocked wakes the oldest waiting Pop caller, if any. Must be called with q.mu held.
func (q *BoundedQueue) signalOneLocked() {
	elem := q.waiters.Front()
	if elem == nil {
		return
	}
	w := q.waiters.Remove(elem).(*queueWaiter)
	w.signaled = true
	close(w.ch)
}

// broadcastLocked wakes all waiting Pop callers. Must be called with q.mu held.
func (q *BoundedQueue) broadcastLocked() {
	for elem := q.waiters.Front(); elem != nil; {
		next := elem.Next()
		w := q.waiters.Remove(elem).(*queueWaiter)
		w.signaled = true
		close(w.ch)
		elem = next
	}
}

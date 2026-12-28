package cluster

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
)

var (
	// ErrRevisionCompacted indicates the requested watch revision is no longer
	// available in store history and the caller must perform a full List resync.
	ErrRevisionCompacted = errors.New("membership revision compacted; full resync required")
	// ErrEpochChanged indicates the membership store restarted with a new epoch
	// and the caller must perform an explicit epoch reset and full List snapshot.
	ErrEpochChanged = errors.New("membership store epoch changed; full resync required")
	// ErrRegistryStopped is returned when starting membership sync on a stopped registry.
	ErrRegistryStopped = errors.New("cluster registry stopped")
	// ErrSyncAlreadyRunning is returned when StartMembershipSync is called more than once.
	ErrSyncAlreadyRunning = errors.New("membership sync already running")
	// ErrNilMembershipStore is returned when StartMembershipSync receives a nil store.
	ErrNilMembershipStore = errors.New("membership store is nil")
)

// MemberRecord describes shared desired worker membership state synchronized
// across gateway instances. Process-local runtime state (breaker health,
// active-request counters, and KV cache) is intentionally excluded.
type MemberRecord struct {
	ID            string `json:"id"`
	URL           string `json:"url"`
	MaxConcurrent int64  `json:"max_concurrent"`
	IsMock        bool   `json:"is_mock"`
	Draining      bool   `json:"draining"`
	Revision      uint64 `json:"revision"`
}

// MembershipEventType identifies a change emitted by a MembershipStore watch.
type MembershipEventType string

const (
	MembershipPut    MembershipEventType = "put"
	MembershipDelete MembershipEventType = "delete"
	MembershipReset  MembershipEventType = "reset"
)

// MembershipEvent represents a single monotonic revision update from a MembershipStore.
type MembershipEvent struct {
	Type     MembershipEventType `json:"type"`
	Record   MemberRecord        `json:"record,omitempty"`
	Revision uint64              `json:"revision"`
}

// MembershipStore defines a backend-agnostic source of truth for desired worker
// membership with monotonic revisions and watch/resync support.
//
// Stage 3.4A provides MemoryMembershipStore for deterministic single-process tests;
// Stage 3.4B adds an HTTP-backed single-node control plane for cross-process testing.
// Production high availability requires a consensus-backed adapter such as etcd.
type MembershipStore interface {
	Put(ctx context.Context, record MemberRecord) (uint64, error)
	SetDraining(ctx context.Context, workerID string, draining bool) (uint64, error)
	Delete(ctx context.Context, workerID string) (uint64, error)
	List(ctx context.Context) ([]MemberRecord, uint64, error)
	Watch(ctx context.Context, sinceRevision uint64) (<-chan MembershipEvent, error)
}

func validateMemberRecord(rec MemberRecord) error {
	if strings.TrimSpace(rec.ID) == "" {
		return fmt.Errorf("%w: empty worker ID", ErrInvalidWorker)
	}
	if err := validateWorkerURL(rec.URL); err != nil {
		return err
	}
	if rec.MaxConcurrent < 0 {
		return fmt.Errorf("%w: max_concurrent must be non-negative", ErrInvalidWorker)
	}
	return nil
}

func effectiveMaxConcurrent(maxConcurrent int64) int64 {
	if maxConcurrent <= 0 {
		return 256
	}
	return maxConcurrent
}

type memWatcher struct {
	ch     chan MembershipEvent
	closed bool
	stop   func() bool
}

// MemoryMembershipStore is a deterministic, thread-safe, watchable in-memory
// MembershipStore for unit and integration testing.
type MemoryMembershipStore struct {
	mu                   sync.Mutex
	members              map[string]MemberRecord
	revision             uint64
	minAvailableRevision uint64
	history              []MembershipEvent
	watchers             map[*memWatcher]struct{}
}

// NewMemoryMembershipStore creates an empty MemoryMembershipStore.
func NewMemoryMembershipStore() *MemoryMembershipStore {
	return &MemoryMembershipStore{
		members:  make(map[string]MemberRecord),
		history:  make([]MembershipEvent, 0),
		watchers: make(map[*memWatcher]struct{}),
	}
}

// Put validates and upserts a member record, returning its monotonic revision.
// Changing URL, MaxConcurrent, or IsMock while the existing member is draining
// is rejected with ErrWorkerDraining.
func (s *MemoryMembershipStore) Put(ctx context.Context, record MemberRecord) (uint64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if err := validateMemberRecord(record); err != nil {
		return 0, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, exists := s.members[record.ID]; exists && existing.Draining {
		if existing.URL != record.URL ||
			effectiveMaxConcurrent(existing.MaxConcurrent) != effectiveMaxConcurrent(record.MaxConcurrent) ||
			existing.IsMock != record.IsMock {
			return 0, fmt.Errorf("worker %s: %w", record.ID, ErrWorkerDraining)
		}
	}

	s.revision++
	record.Revision = s.revision
	s.members[record.ID] = record

	ev := MembershipEvent{
		Type:     MembershipPut,
		Record:   record,
		Revision: s.revision,
	}
	s.appendAndBroadcastLocked(ev)
	return s.revision, nil
}

// SetDraining updates only the administrative drain flag of an existing member.
func (s *MemoryMembershipStore) SetDraining(ctx context.Context, workerID string, draining bool) (uint64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, exists := s.members[workerID]
	if !exists {
		return 0, ErrWorkerNotFound
	}

	s.revision++
	rec.Draining = draining
	rec.Revision = s.revision
	s.members[workerID] = rec

	ev := MembershipEvent{
		Type:     MembershipPut,
		Record:   rec,
		Revision: s.revision,
	}
	s.appendAndBroadcastLocked(ev)
	return s.revision, nil
}

// Delete removes a member record. Deleting an unknown ID is a safe no-op.
func (s *MemoryMembershipStore) Delete(ctx context.Context, workerID string) (uint64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if workerID == "" {
		s.mu.Lock()
		rev := s.revision
		s.mu.Unlock()
		return rev, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.members[workerID]; !exists {
		return s.revision, nil
	}
	delete(s.members, workerID)
	s.revision++

	ev := MembershipEvent{
		Type:     MembershipDelete,
		Record:   MemberRecord{ID: workerID, Revision: s.revision},
		Revision: s.revision,
	}
	s.appendAndBroadcastLocked(ev)
	return s.revision, nil
}

// List returns a consistent snapshot of desired members sorted by ID along with
// the current monotonic store revision.
func (s *MemoryMembershipStore) List(ctx context.Context) ([]MemberRecord, uint64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]MemberRecord, 0, len(s.members))
	for _, rec := range s.members {
		out = append(out, rec)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out, s.revision, nil
}

// Compact trims stored event history up through upToRevision. Subsequent Watch
// calls requesting a revision strictly below the compacted watermark receive
// ErrRevisionCompacted and must resync via List.
func (s *MemoryMembershipStore) Compact(upToRevision uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if upToRevision > s.revision {
		upToRevision = s.revision
	}
	if upToRevision <= s.minAvailableRevision {
		return
	}
	s.minAvailableRevision = upToRevision

	keepIdx := len(s.history)
	for i, ev := range s.history {
		if ev.Revision > upToRevision {
			keepIdx = i
			break
		}
	}
	if keepIdx > 0 {
		remaining := make([]MembershipEvent, len(s.history)-keepIdx)
		copy(remaining, s.history[keepIdx:])
		s.history = remaining
	}
}

// Watch streams membership events with Revision > sinceRevision until ctx is
// cancelled or the watcher buffer overflows (forcing reconnect/resync).
func (s *MemoryMembershipStore) Watch(ctx context.Context, sinceRevision uint64) (<-chan MembershipEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if sinceRevision < s.minAvailableRevision {
		return nil, ErrRevisionCompacted
	}

	backlog := make([]MembershipEvent, 0)
	for _, ev := range s.history {
		if ev.Revision > sinceRevision {
			backlog = append(backlog, ev)
		}
	}

	bufSize := 64
	if len(backlog) > bufSize {
		bufSize = len(backlog)
	}
	w := &memWatcher{
		ch: make(chan MembershipEvent, bufSize),
	}
	for _, ev := range backlog {
		w.ch <- ev
	}
	s.watchers[w] = struct{}{}
	w.stop = context.AfterFunc(ctx, func() {
		s.closeWatcher(w)
	})
	return w.ch, nil
}

func (s *MemoryMembershipStore) appendAndBroadcastLocked(ev MembershipEvent) {
	s.history = append(s.history, ev)
	for w := range s.watchers {
		if w.closed {
			continue
		}
		select {
		case w.ch <- ev:
		default:
			// Slow watcher overflows: close and disconnect so it reconnects cleanly
			// without blocking store mutations.
			s.closeWatcherLocked(w)
		}
	}
}

func (s *MemoryMembershipStore) closeWatcher(w *memWatcher) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeWatcherLocked(w)
}

func (s *MemoryMembershipStore) closeWatcherLocked(w *memWatcher) {
	if w.closed {
		return
	}
	w.closed = true
	delete(s.watchers, w)
	if w.stop != nil {
		w.stop()
	}
	close(w.ch)
}

package router

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

var (
	// ErrNoHealthyWorkers is returned when no workers in the ring are available.
	ErrNoHealthyWorkers = errors.New("no healthy workers available in hash ring")
	// ErrRingEmpty is returned when the hash ring has zero workers.
	ErrRingEmpty = errors.New("hash ring is empty")
)

// HashRing implements consistent hashing with virtual nodes for KV-cache affinity.
//
// Cross-instance deterministic placement assumes no 64-bit hash collisions or
// identical membership insertion order; when a virtual-node hash collides with
// an already-occupied slot, probing deterministically assigns the next free hash
// for that insertion sequence.
type HashRing struct {
	mu           sync.RWMutex
	vnodeCount   int
	ring         []uint64            // Sorted slice of virtual node hashes
	nodeMap      map[uint64]string   // Map from virtual node hash to WorkerID
	workers      map[string]bool     // Set of registered worker IDs
	workerHashes map[string][]uint64 // Actual ring hashes owned by each worker (including probed hashes)
}

// NewHashRing creates a consistent hash ring with the specified virtual nodes per physical worker.
func NewHashRing(vnodes int) *HashRing {
	if vnodes <= 0 {
		vnodes = 64
	}
	return &HashRing{
		vnodeCount:   vnodes,
		nodeMap:      make(map[uint64]string),
		workers:      make(map[string]bool),
		workerHashes: make(map[string][]uint64),
		ring:         make([]uint64, 0),
	}
}

// AddWorker inserts a physical worker node and its virtual nodes onto the ring.
// Blank worker IDs and duplicate registrations are safe no-ops. Valid IDs are
// preserved verbatim (not trimmed). Existing placement is preserved when no
// collision occurs; collisions probe deterministically without overwriting
// another worker's slot.
func (hr *HashRing) AddWorker(workerID string) {
	if strings.TrimSpace(workerID) == "" {
		return
	}

	hr.mu.Lock()
	defer hr.mu.Unlock()

	if hr.workers[workerID] {
		return
	}
	hr.workers[workerID] = true

	owned := make([]uint64, 0, hr.vnodeCount)
	for i := 0; i < hr.vnodeCount; i++ {
		baseKey := workerID + "#vnode" + strconv.Itoa(i)
		hash := HashPrefix(baseKey)
		for attempt := 1; ; attempt++ {
			if _, taken := hr.nodeMap[hash]; !taken {
				break
			}
			hash = HashPrefix(baseKey + "#c" + strconv.Itoa(attempt))
		}
		hr.ring = append(hr.ring, hash)
		hr.nodeMap[hash] = workerID
		owned = append(owned, hash)
	}
	hr.workerHashes[workerID] = owned

	sort.Slice(hr.ring, func(i, j int) bool {
		return hr.ring[i] < hr.ring[j]
	})
}

// RemoveWorker removes a worker and only the virtual node hashes it owns
// (including any collision-probed hashes). Empty and unknown IDs are safe no-ops.
func (hr *HashRing) RemoveWorker(workerID string) {
	if workerID == "" {
		return
	}

	hr.mu.Lock()
	defer hr.mu.Unlock()

	if !hr.workers[workerID] {
		return
	}
	delete(hr.workers, workerID)

	ownedList := hr.workerHashes[workerID]
	delete(hr.workerHashes, workerID)
	owned := make(map[uint64]struct{}, len(ownedList))
	for _, h := range ownedList {
		owned[h] = struct{}{}
	}

	capHint := len(hr.ring) - len(owned)
	if capHint < 0 {
		capHint = 0
	}
	newRing := make([]uint64, 0, capHint)
	for _, hash := range hr.ring {
		if _, mine := owned[hash]; mine && hr.nodeMap[hash] == workerID {
			delete(hr.nodeMap, hash)
			continue
		}
		newRing = append(newRing, hash)
	}
	hr.ring = newRing
}

// GetWorker maps a PrefixHash to the primary consistent hash worker.
// If isHealthy callback is provided and returns false, it traverses clockwise to find
// the next surviving worker (automatic circuit breaker failover).
func (hr *HashRing) GetWorker(prefixHash uint64, isHealthy func(workerID string) bool) (string, error) {
	hr.mu.RLock()
	defer hr.mu.RUnlock()

	if len(hr.ring) == 0 {
		return "", ErrRingEmpty
	}

	// Binary search for the first virtual node >= prefixHash
	idx := sort.Search(len(hr.ring), func(i int) bool {
		return hr.ring[i] >= prefixHash
	})

	if idx >= len(hr.ring) {
		idx = 0 // Wrap around to the start of the ring
	}

	// If no health filter is provided, return direct hashed node
	if isHealthy == nil {
		hash := hr.ring[idx]
		return hr.nodeMap[hash], nil
	}

	// Fast path: check primary worker before allocating a visited map.
	primaryID := hr.nodeMap[hr.ring[idx]]
	if isHealthy(primaryID) {
		return primaryID, nil
	}

	// Traverse clockwise to find the first healthy worker
	checked := make(map[string]bool, len(hr.workers))
	checked[primaryID] = true
	n := len(hr.ring)
	for i := 1; i < n; i++ {
		currIdx := (idx + i) % n
		hash := hr.ring[currIdx]
		workerID := hr.nodeMap[hash]

		if checked[workerID] {
			continue
		}
		checked[workerID] = true

		if isHealthy(workerID) {
			return workerID, nil
		}
	}

	return "", ErrNoHealthyWorkers
}

// Workers returns all registered physical worker IDs.
func (hr *HashRing) Workers() []string {
	hr.mu.RLock()
	defer hr.mu.RUnlock()

	res := make([]string, 0, len(hr.workers))
	for w := range hr.workers {
		res = append(res, w)
	}
	sort.Strings(res)
	return res
}

// DumpRingState outputs summary information about virtual node distribution.
func (hr *HashRing) DumpRingState() string {
	hr.mu.RLock()
	defer hr.mu.RUnlock()
	return fmt.Sprintf("Ring with %d workers and %d virtual nodes", len(hr.workers), len(hr.ring))
}

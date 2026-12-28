package router

import (
	"errors"
	"sort"
	"testing"
)

func TestHashRingEmptyAndInvalidOperations(t *testing.T) {
	hr := NewHashRing(0) // defaults to 64
	if hr.vnodeCount != 64 {
		t.Fatalf("expected default vnodeCount=64, got %d", hr.vnodeCount)
	}
	if _, err := hr.GetWorker(123, nil); !errors.Is(err, ErrRingEmpty) {
		t.Fatalf("expected ErrRingEmpty, got %v", err)
	}

	hr.AddWorker("")
	hr.AddWorker("   ")
	if len(hr.Workers()) != 0 || len(hr.ring) != 0 {
		t.Fatal("expected blank worker IDs ignored")
	}

	hr.RemoveWorker("")
	hr.RemoveWorker("unknown")
	if len(hr.Workers()) != 0 {
		t.Fatal("expected unknown remove to be a no-op")
	}
}

func TestHashRingDeterministicAcrossInsertionOrders(t *testing.T) {
	r1 := NewHashRing(32)
	r1.AddWorker("Worker-1")
	r1.AddWorker("Worker-2")
	r1.AddWorker("Worker-3")

	r2 := NewHashRing(32)
	r2.AddWorker("Worker-3")
	r2.AddWorker("Worker-1")
	r2.AddWorker("Worker-2")

	for i := uint64(0); i < 500; i++ {
		h := HashPrefix("probe-" + string(rune('a'+i%26)))
		h ^= i * 2654435761
		w1, err1 := r1.GetWorker(h, nil)
		w2, err2 := r2.GetWorker(h, nil)
		if err1 != nil || err2 != nil || w1 != w2 {
			t.Fatalf("hash %d mismatch: r1=(%s,%v) r2=(%s,%v)", h, w1, err1, w2, err2)
		}
	}

	// Duplicate AddWorker must be idempotent.
	r1.AddWorker("Worker-1")
	if got := len(r1.ring); got != 3*32 {
		t.Fatalf("expected 96 virtual nodes after duplicate AddWorker, got %d", got)
	}
}

func TestHashRingAddRemoveConsistency(t *testing.T) {
	hr := NewHashRing(16)
	hr.AddWorker("Worker-1")
	hr.AddWorker("Worker-2")
	hr.AddWorker("Worker-3")

	hr.RemoveWorker("Worker-2")
	if got := len(hr.ring); got != 2*16 {
		t.Fatalf("expected 32 ring entries after removing Worker-2, got %d", got)
	}
	if !sort.SliceIsSorted(hr.ring, func(i, j int) bool { return hr.ring[i] < hr.ring[j] }) {
		t.Fatal("expected ring to remain sorted after removal")
	}
	for _, h := range hr.ring {
		if hr.nodeMap[h] == "Worker-2" {
			t.Fatalf("found leftover virtual node for removed Worker-2 at hash %d", h)
		}
	}
	if got := hr.Workers(); len(got) != 2 || got[0] != "Worker-1" || got[1] != "Worker-3" {
		t.Fatalf("unexpected remaining workers: %v", got)
	}
}

func TestHashRingCollisionProbingAndSafeRemoval(t *testing.T) {
	hr := NewHashRing(4)
	// Pre-seed the exact base hash for Worker-B#vnode0 as owned by Worker-A.
	collidingHash := HashPrefix("Worker-B#vnode0")
	hr.workers["Worker-A"] = true
	hr.workerHashes["Worker-A"] = []uint64{collidingHash}
	hr.nodeMap[collidingHash] = "Worker-A"
	hr.ring = []uint64{collidingHash}

	// Adding Worker-B must probe to a distinct hash without overwriting Worker-A's slot.
	hr.AddWorker("Worker-B")
	if owner := hr.nodeMap[collidingHash]; owner != "Worker-A" {
		t.Fatalf("collision overwrote Worker-A slot: got owner %q", owner)
	}
	if len(hr.ring) != 1+4 {
		t.Fatalf("expected 5 total ring entries (1 A + 4 B), got %d", len(hr.ring))
	}
	if len(hr.workerHashes["Worker-B"]) != 4 {
		t.Fatalf("expected 4 owned hashes tracked for Worker-B, got %d", len(hr.workerHashes["Worker-B"]))
	}
	for _, h := range hr.workerHashes["Worker-B"] {
		if h == collidingHash {
			t.Fatal("Worker-B claimed Worker-A's colliding hash")
		}
	}

	// Removing Worker-B must remove all 4 of its (including probed) hashes while
	// leaving Worker-A's colliding slot completely intact.
	hr.RemoveWorker("Worker-B")
	if owner := hr.nodeMap[collidingHash]; owner != "Worker-A" {
		t.Fatalf("removing Worker-B deleted Worker-A's colliding slot: got %q", owner)
	}
	if len(hr.ring) != 1 || hr.ring[0] != collidingHash {
		t.Fatalf("expected only Worker-A's slot remaining, got ring=%v", hr.ring)
	}
}

func TestHashRingFailoverTraversal(t *testing.T) {
	hr := NewHashRing(8)
	hr.AddWorker("Worker-1")
	hr.AddWorker("Worker-2")
	hr.AddWorker("Worker-3")

	probeHash := hr.ring[len(hr.ring)-1] + 1 // forces wrap-around to index 0
	primary, err := hr.GetWorker(probeHash, nil)
	if err != nil {
		t.Fatalf("primary lookup failed: %v", err)
	}

	visited := make(map[string]int)
	got, err := hr.GetWorker(probeHash, func(workerID string) bool {
		visited[workerID]++
		return workerID != primary
	})
	if err != nil {
		t.Fatalf("failover lookup failed: %v", err)
	}
	if got == primary {
		t.Fatalf("expected failover away from unhealthy primary %s", primary)
	}
	if visited[primary] != 1 {
		t.Fatalf("expected primary visited once, got %d", visited[primary])
	}

	// All unhealthy -> ErrNoHealthyWorkers, each worker checked at most once.
	allVisited := make(map[string]int)
	if _, err := hr.GetWorker(probeHash, func(workerID string) bool {
		allVisited[workerID]++
		return false
	}); !errors.Is(err, ErrNoHealthyWorkers) {
		t.Fatalf("expected ErrNoHealthyWorkers, got %v", err)
	}
	if len(allVisited) != 3 {
		t.Fatalf("expected all 3 workers checked, got %v", allVisited)
	}
	for id, count := range allVisited {
		if count != 1 {
			t.Fatalf("expected worker %s checked once, got %d", id, count)
		}
	}
}

func TestHashRingGetWorkerPrimaryFastPath(t *testing.T) {
	hr := NewHashRing(64)
	hr.AddWorker("Worker-1")
	hr.AddWorker("Worker-2")
	hr.AddWorker("Worker-3")

	const hash uint64 = 0x9e3779b97f4a7c15
	expected, err := hr.GetWorker(hash, nil)
	if err != nil {
		t.Fatalf("GetWorker failed: %v", err)
	}

	calls := 0
	got, err := hr.GetWorker(hash, func(id string) bool {
		calls++
		return true
	})
	if err != nil || got != expected || calls != 1 {
		t.Fatalf("expected primary %s in 1 filter call, got %s (calls=%d err=%v)", expected, got, calls, err)
	}
}

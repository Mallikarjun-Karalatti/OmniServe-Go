package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"omniserve/internal/cluster"
)

func TestParseSeedWorkersAndHealth(t *testing.T) {
	seeds, err := parseSeedWorkers("Worker-1=http://worker-1:9001, Worker-2=http://worker-2:9002", 32)
	if err != nil || len(seeds) != 2 || seeds[0].ID != "Worker-1" || seeds[1].MaxConcurrent != 32 {
		t.Fatalf("unexpected seeds: %+v err=%v", seeds, err)
	}
	if _, err := parseSeedWorkers("missing-equals", 32); err == nil {
		t.Fatal("expected error for malformed seed entry")
	}

	srv := cluster.NewHTTPMembershipServer(nil)
	rr := httptest.NewRecorder()
	newMembershipMux(srv).ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 on /health, got %d", rr.Code)
	}
}

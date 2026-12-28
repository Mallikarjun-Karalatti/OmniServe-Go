package proxy

import (
	"bytes"
	"testing"
)

func TestPutBufferCapDiscardsOversizedBuffers(t *testing.T) {
	// PutBuffer(nil) must be a safe no-op.
	PutBuffer(nil)

	oversized := bytes.NewBuffer(make([]byte, 0, maxPooledBufferCap+1))
	oversized.WriteString("outlier")
	PutBuffer(oversized)
	if oversized.Len() != 0 {
		t.Fatalf("expected oversized buffer reset, got len=%d", oversized.Len())
	}

	// Normal buffers must be reset and remain usable from the pool.
	normal := GetBuffer()
	normal.WriteString("hello")
	PutBuffer(normal)

	got := GetBuffer()
	defer PutBuffer(got)
	if got.Len() != 0 {
		t.Fatalf("expected clean pooled buffer, got len=%d", got.Len())
	}
	if got.Cap() > maxPooledBufferCap {
		t.Fatalf("expected pooled buffer cap <= %d, got %d", maxPooledBufferCap, got.Cap())
	}
}

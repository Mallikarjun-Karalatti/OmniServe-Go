package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"omniserve/internal/scheduler"
	"omniserve/internal/telemetry"
)

// ErrIncompleteStream is returned when ResponseChan closes before an IsLast chunk arrives.
var ErrIncompleteStream = errors.New("upstream stream closed before completion")

var bufferPool = sync.Pool{
	New: func() any {
		return bytes.NewBuffer(make([]byte, 0, 1024))
	},
}

// GetBuffer fetches a clean byte buffer from sync.Pool.
func GetBuffer() *bytes.Buffer {
	buf := bufferPool.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

const maxPooledBufferCap = 64 * 1024

// PutBuffer returns a buffer to sync.Pool, discarding oversized buffers so
// outlier responses cannot pin large allocations indefinitely.
func PutBuffer(buf *bytes.Buffer) {
	if buf == nil {
		return
	}
	buf.Reset()
	if buf.Cap() > maxPooledBufferCap {
		return
	}
	bufferPool.Put(buf)
}

// OpenAIChatChunkDelta represents content changes in a stream chunk.
type OpenAIChatChunkDelta struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
}

// OpenAIChatChunkChoice represents a choice in an OpenAI chunk.
type OpenAIChatChunkChoice struct {
	Index        int                  `json:"index"`
	Delta        OpenAIChatChunkDelta `json:"delta"`
	FinishReason *string              `json:"finish_reason"`
}

// OpenAIChatChunk is the OpenAI-compatible streaming response payload.
type OpenAIChatChunk struct {
	ID                string                  `json:"id"`
	Object            string                  `json:"object"`
	Created           int64                   `json:"created"`
	Model             string                  `json:"model"`
	SystemFingerprint string                  `json:"system_fingerprint,omitempty"`
	Choices           []OpenAIChatChunkChoice `json:"choices"`
}

// StreamSSEResponse streams token chunks from req.ResponseChan to the client using net/http.Flusher.
func StreamSSEResponse(
	w http.ResponseWriter,
	r *http.Request,
	req *scheduler.Request,
	modelName string,
) error {
	return streamSSEResponse(w, r, req, modelName, nil)
}

func streamSSEResponse(
	w http.ResponseWriter,
	r *http.Request,
	req *scheduler.Request,
	modelName string,
	metrics *telemetry.MetricsCollector,
) error {
	if req == nil || req.ResponseChan == nil {
		if req != nil && req.CancelFunc != nil {
			req.CancelFunc()
		}
		http.Error(w, "Invalid stream request", http.StatusInternalServerError)
		return fmt.Errorf("invalid stream request: nil request or response channel")
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported by client connection", http.StatusInternalServerError)
		return fmt.Errorf("flusher unsupported")
	}

	// Set required SSE streaming headers
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	if metrics != nil {
		metrics.IncActiveStreams()
		defer metrics.DecActiveStreams()
	}

	createdTimestamp := time.Now().Unix()
	firstChunk := true

	clientCtx := r.Context()

	for {
		select {
		case <-clientCtx.Done():
			// Client disconnected prematurely — cancel upstream inference!
			if req.CancelFunc != nil {
				req.CancelFunc()
			}
			if metrics != nil {
				metrics.RecordStreamError("client_cancelled")
			}
			return clientCtx.Err()

		case chunk, ok := <-req.ResponseChan:
			if !ok {
				// Channel closed before receiving an IsLast chunk; report an SSE error without [DONE].
				errPayload := map[string]any{
					"error": map[string]string{
						"message": ErrIncompleteStream.Error(),
						"type":    "server_error",
						"code":    "incomplete_stream",
					},
				}
				if writeErr := writeSSEError(w, flusher, req, errPayload); writeErr != nil {
					if metrics != nil {
						metrics.RecordStreamError("write_failed")
					}
					return writeErr
				}
				if metrics != nil {
					metrics.RecordStreamError("incomplete_upstream")
				}
				return ErrIncompleteStream
			}

			if chunk.Err != nil {
				// Write error payload without [DONE].
				errPayload := map[string]any{
					"error": map[string]string{
						"message": chunk.Err.Error(),
						"type":    "server_error",
					},
				}
				if writeErr := writeSSEError(w, flusher, req, errPayload); writeErr != nil {
					if metrics != nil {
						metrics.RecordStreamError("write_failed")
					}
					return writeErr
				}
				if metrics != nil {
					metrics.RecordStreamError("upstream_error")
				}
				return chunk.Err
			}

			// Format chunk into OpenAI chat completion chunk
			buf := GetBuffer()

			var delta OpenAIChatChunkDelta
			if firstChunk {
				delta.Role = "assistant"
				delta.Content = chunk.Content
				firstChunk = false
			} else {
				delta.Content = chunk.Content
			}

			var finishReason *string
			if chunk.IsLast {
				stop := "stop"
				finishReason = &stop
			}

			respChunk := OpenAIChatChunk{
				ID:                req.ID,
				Object:            "chat.completion.chunk",
				Created:           createdTimestamp,
				Model:             modelName,
				SystemFingerprint: chunk.WorkerID,
				Choices: []OpenAIChatChunkChoice{
					{
						Index:        0,
						Delta:        delta,
						FinishReason: finishReason,
					},
				},
			}

			encoded, err := json.Marshal(respChunk)
			if err == nil {
				buf.WriteString("data: ")
				buf.Write(encoded)
				buf.WriteString("\n\n")
				_, writeErr := w.Write(buf.Bytes())
				if writeErr != nil {
					PutBuffer(buf)
					if req.CancelFunc != nil {
						req.CancelFunc()
					}
					if metrics != nil {
						metrics.RecordStreamError("write_failed")
					}
					return writeErr
				}
				flusher.Flush()
			}
			PutBuffer(buf)

			if chunk.IsLast {
				// Write standard termination
				doneBuf := GetBuffer()
				doneBuf.WriteString("data: [DONE]\n\n")
				_, _ = w.Write(doneBuf.Bytes())
				flusher.Flush()
				PutBuffer(doneBuf)
				return nil
			}
		}
	}
}

// writeSSEError writes a single SSE error event using a pooled buffer.
// On write failure, it cancels the upstream request when CancelFunc is set
// and returns the write error.
func writeSSEError(
	w http.ResponseWriter,
	flusher http.Flusher,
	req *scheduler.Request,
	payload map[string]any,
) error {
	buf := GetBuffer()
	defer PutBuffer(buf)

	data, _ := json.Marshal(payload)
	buf.WriteString("data: ")
	buf.Write(data)
	buf.WriteString("\n\n")
	if _, writeErr := w.Write(buf.Bytes()); writeErr != nil {
		if req.CancelFunc != nil {
			req.CancelFunc()
		}
		return writeErr
	}
	flusher.Flush()
	return nil
}

// StreamMetricsSSE streams real-time telemetry snapshots every interval (e.g. 500ms) to clients.
func StreamMetricsSSE(
	ctx context.Context,
	w http.ResponseWriter,
	r *http.Request,
	interval time.Duration,
	getSnapshot func() any,
) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	clientCtx := r.Context()

	for {
		select {
		case <-clientCtx.Done():
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			snapshot := getSnapshot()
			buf := GetBuffer()
			data, err := json.Marshal(snapshot)
			if err == nil {
				buf.WriteString("data: ")
				buf.Write(data)
				buf.WriteString("\n\n")
				_, writeErr := w.Write(buf.Bytes())
				if writeErr != nil {
					PutBuffer(buf)
					return
				}
				flusher.Flush()
			}
			PutBuffer(buf)
		}
	}
}

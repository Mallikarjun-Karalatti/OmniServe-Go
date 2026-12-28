package cluster

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	membershipEpochHeader         = "X-Membership-Epoch"
	defaultMaxWatchers            = 128
	defaultWatchKeepaliveInterval = 15 * time.Second
	defaultHTTPStoreRPCTimeout    = 5 * time.Second
	maxMembershipRequestBytes     = 64 << 10 // 64 KiB
	maxMembershipListRespBytes    = 1 << 20  // 1 MiB
	maxMembershipMutRespBytes     = 64 << 10 // 64 KiB
	maxMembershipSSEEventBytes    = 1 << 20  // 1 MiB
)

// ErrTooManyWatchers is returned when HTTPMembershipServer reaches its maxWatchers cap.
var ErrTooManyWatchers = errors.New("membership watch capacity reached")

// HTTPMembershipServerOption configures HTTPMembershipServer.
type HTTPMembershipServerOption func(*HTTPMembershipServer)

// WithAuthToken requires Authorization: Bearer <token> on every membership endpoint
// (including SSE watches), compared in constant time. An empty token disables auth
// for controlled local testing only; exposed deployments must enable auth and TLS.
func WithAuthToken(token string) HTTPMembershipServerOption {
	return func(s *HTTPMembershipServer) {
		s.authToken = token
	}
}

// WithMaxWatchers bounds concurrent active SSE watch connections (default 128).
// Non-positive values are ignored.
func WithMaxWatchers(n int) HTTPMembershipServerOption {
	return func(s *HTTPMembershipServer) {
		if n > 0 {
			s.maxWatchers = n
		}
	}
}

// WithKeepaliveInterval configures the SSE comment keepalive interval (default 15s).
// Non-positive values are ignored.
func WithKeepaliveInterval(d time.Duration) HTTPMembershipServerOption {
	return func(s *HTTPMembershipServer) {
		if d > 0 {
			s.keepaliveInterval = d
		}
	}
}

func generateMembershipEpoch() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// HTTPMembershipServer exposes a single-node, in-memory-backed HTTP/SSE control
// plane for MembershipStore.
//
// Important limitation: this server is NOT a consensus system, does NOT persist
// state across restarts, and does NOT provide high availability. It demonstrates
// real cross-process synchronization and recovery behind MembershipStore;
// production HA requires a consensus-backed backend such as etcd. It does not
// terminate TLS itself; production deployments must use a trusted network or
// TLS termination.
type HTTPMembershipServer struct {
	store             *MemoryMembershipStore
	epoch             string
	authToken         string
	maxWatchers       int
	activeWatchers    atomic.Int64
	keepaliveInterval time.Duration
	mux               *http.ServeMux
}

// NewHTTPMembershipServer creates an HTTPMembershipServer backed by store
// (or a fresh MemoryMembershipStore when store is nil).
func NewHTTPMembershipServer(store *MemoryMembershipStore, opts ...HTTPMembershipServerOption) *HTTPMembershipServer {
	if store == nil {
		store = NewMemoryMembershipStore()
	}
	s := &HTTPMembershipServer{
		store:             store,
		epoch:             generateMembershipEpoch(),
		maxWatchers:       defaultMaxWatchers,
		keepaliveInterval: defaultWatchKeepaliveInterval,
		mux:               http.NewServeMux(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	s.registerRoutes()
	return s
}

// Epoch returns this server instance's unique random epoch identifier.
func (s *HTTPMembershipServer) Epoch() string {
	return s.epoch
}

// Compact trims internal history up through upToRevision. It is intentionally
// exposed as a Go method only (no HTTP /compact endpoint).
func (s *HTTPMembershipServer) Compact(upToRevision uint64) {
	s.store.Compact(upToRevision)
}

func (s *HTTPMembershipServer) registerRoutes() {
	s.mux.HandleFunc("GET /v1/membership/members", s.handleList)
	s.mux.HandleFunc("PUT /v1/membership/members/{id}", s.handlePut)
	s.mux.HandleFunc("POST /v1/membership/members/{id}/drain", s.handleDrain)
	s.mux.HandleFunc("DELETE /v1/membership/members/{id}", s.handleDelete)
	s.mux.HandleFunc("GET /v1/membership/watch", s.handleWatch)
}

// ServeHTTP serves membership control-plane endpoints with epoch header and
// optional constant-time bearer authentication.
func (s *HTTPMembershipServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set(membershipEpochHeader, s.epoch)
	if !s.authorize(r) {
		writeMembershipJSONError(w, http.StatusUnauthorized, "unauthorized", "Missing or invalid bearer token.")
		return
	}
	// Handle escaped slashes (%2F) inside {id} cleanly without double-decoding
	// ServeMux PathValue results.
	if s.handleEscapedMemberRoute(w, r) {
		return
	}
	s.mux.ServeHTTP(w, r)
}

func (s *HTTPMembershipServer) handleEscapedMemberRoute(w http.ResponseWriter, r *http.Request) bool {
	rawPath := r.URL.EscapedPath()
	const prefix = "/v1/membership/members/"
	if !strings.HasPrefix(rawPath, prefix) {
		return false
	}
	rest := strings.TrimPrefix(rawPath, prefix)
	if !strings.Contains(strings.ToLower(rest), "%2f") {
		return false
	}

	switch r.Method {
	case http.MethodPost:
		if !strings.HasSuffix(rest, "/drain") {
			return false
		}
		escapedID := strings.TrimSuffix(rest, "/drain")
		if strings.Contains(escapedID, "/") {
			return false
		}
		id, err := url.PathUnescape(escapedID)
		if err != nil {
			writeMembershipJSONError(w, http.StatusBadRequest, "invalid_worker", "Malformed worker ID path encoding.")
			return true
		}
		s.drainByID(w, r, id)
		return true
	case http.MethodPut:
		if strings.Contains(rest, "/") {
			return false
		}
		id, err := url.PathUnescape(rest)
		if err != nil {
			writeMembershipJSONError(w, http.StatusBadRequest, "invalid_worker", "Malformed worker ID path encoding.")
			return true
		}
		s.putByID(w, r, id)
		return true
	case http.MethodDelete:
		if strings.Contains(rest, "/") {
			return false
		}
		id, err := url.PathUnescape(rest)
		if err != nil {
			writeMembershipJSONError(w, http.StatusBadRequest, "invalid_worker", "Malformed worker ID path encoding.")
			return true
		}
		s.deleteByID(w, r, id)
		return true
	default:
		return false
	}
}

func (s *HTTPMembershipServer) authorize(r *http.Request) bool {
	if s.authToken == "" {
		return true
	}
	authz := r.Header.Get("Authorization")
	const bearer = "Bearer "
	if !strings.HasPrefix(authz, bearer) {
		return false
	}
	got := strings.TrimPrefix(authz, bearer)
	return subtle.ConstantTimeCompare([]byte(got), []byte(s.authToken)) == 1
}

type membershipListResponse struct {
	Members  []MemberRecord `json:"members"`
	Revision uint64         `json:"revision"`
	Epoch    string         `json:"epoch"`
}

type membershipRevisionResponse struct {
	Revision uint64 `json:"revision"`
	Epoch    string `json:"epoch"`
}

type membershipPutRequest struct {
	URL           string `json:"url"`
	MaxConcurrent int64  `json:"max_concurrent"`
	IsMock        bool   `json:"is_mock"`
	Draining      bool   `json:"draining"`
}

type membershipDrainRequest struct {
	Draining bool `json:"draining"`
}

func writeMembershipJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeMembershipJSONError(w http.ResponseWriter, status int, code, msg string) {
	writeMembershipJSON(w, status, map[string]any{
		"error": map[string]string{
			"code":    code,
			"message": msg,
		},
	})
}

func decodeMembershipJSONStrict(w http.ResponseWriter, r *http.Request, dst any) bool {
	if r.Body == nil {
		writeMembershipJSONError(w, http.StatusBadRequest, "invalid_json", "Request body is empty.")
		return false
	}
	defer r.Body.Close()

	limited := http.MaxBytesReader(w, r.Body, maxMembershipRequestBytes)
	dec := json.NewDecoder(limited)
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeMembershipJSONError(w, http.StatusRequestEntityTooLarge, "request_body_too_large", "Request body exceeds maximum allowed size.")
			return false
		}
		writeMembershipJSONError(w, http.StatusBadRequest, "invalid_json", "Invalid JSON payload: "+err.Error())
		return false
	}

	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeMembershipJSONError(w, http.StatusRequestEntityTooLarge, "request_body_too_large", "Request body exceeds maximum allowed size.")
			return false
		}
		writeMembershipJSONError(w, http.StatusBadRequest, "invalid_json", "Request body must contain a single JSON object.")
		return false
	}
	return true
}

func (s *HTTPMembershipServer) handleList(w http.ResponseWriter, r *http.Request) {
	members, rev, err := s.store.List(r.Context())
	if err != nil {
		writeMembershipJSONError(w, http.StatusInternalServerError, "list_failed", err.Error())
		return
	}
	writeMembershipJSON(w, http.StatusOK, membershipListResponse{
		Members:  members,
		Revision: rev,
		Epoch:    s.epoch,
	})
}

func (s *HTTPMembershipServer) handlePut(w http.ResponseWriter, r *http.Request) {
	// PathValue is already decoded once by http.ServeMux; do not call PathUnescape again.
	s.putByID(w, r, r.PathValue("id"))
}

func (s *HTTPMembershipServer) putByID(w http.ResponseWriter, r *http.Request, id string) {
	var body membershipPutRequest
	if !decodeMembershipJSONStrict(w, r, &body) {
		return
	}

	rev, err := s.store.Put(r.Context(), MemberRecord{
		ID:            id,
		URL:           body.URL,
		MaxConcurrent: body.MaxConcurrent,
		IsMock:        body.IsMock,
		Draining:      body.Draining,
	})
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidWorker):
			writeMembershipJSONError(w, http.StatusBadRequest, "invalid_worker", err.Error())
		case errors.Is(err, ErrWorkerDraining):
			writeMembershipJSONError(w, http.StatusConflict, "worker_draining", err.Error())
		default:
			writeMembershipJSONError(w, http.StatusInternalServerError, "put_failed", err.Error())
		}
		return
	}

	writeMembershipJSON(w, http.StatusOK, membershipRevisionResponse{
		Revision: rev,
		Epoch:    s.epoch,
	})
}

func (s *HTTPMembershipServer) handleDrain(w http.ResponseWriter, r *http.Request) {
	s.drainByID(w, r, r.PathValue("id"))
}

func (s *HTTPMembershipServer) drainByID(w http.ResponseWriter, r *http.Request, id string) {
	var body membershipDrainRequest
	if !decodeMembershipJSONStrict(w, r, &body) {
		return
	}

	rev, err := s.store.SetDraining(r.Context(), id, body.Draining)
	if err != nil {
		switch {
		case errors.Is(err, ErrWorkerNotFound):
			writeMembershipJSONError(w, http.StatusNotFound, "worker_not_found", err.Error())
		default:
			writeMembershipJSONError(w, http.StatusInternalServerError, "drain_failed", err.Error())
		}
		return
	}

	writeMembershipJSON(w, http.StatusOK, membershipRevisionResponse{
		Revision: rev,
		Epoch:    s.epoch,
	})
}

func (s *HTTPMembershipServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	s.deleteByID(w, r, r.PathValue("id"))
}

func (s *HTTPMembershipServer) deleteByID(w http.ResponseWriter, r *http.Request, id string) {
	rev, err := s.store.Delete(r.Context(), id)
	if err != nil {
		writeMembershipJSONError(w, http.StatusInternalServerError, "delete_failed", err.Error())
		return
	}
	writeMembershipJSON(w, http.StatusOK, membershipRevisionResponse{
		Revision: rev,
		Epoch:    s.epoch,
	})
}

func (s *HTTPMembershipServer) tryAcquireWatcher() bool {
	limit := int64(s.maxWatchers)
	for {
		curr := s.activeWatchers.Load()
		if curr >= limit {
			return false
		}
		if s.activeWatchers.CompareAndSwap(curr, curr+1) {
			return true
		}
	}
}

func (s *HTTPMembershipServer) handleWatch(w http.ResponseWriter, r *http.Request) {
	sinceRaw := r.URL.Query().Get("since")
	var since uint64
	if sinceRaw != "" {
		parsed, err := strconv.ParseUint(sinceRaw, 10, 64)
		if err != nil {
			writeMembershipJSONError(w, http.StatusBadRequest, "invalid_since", "Query parameter 'since' must be an unsigned integer.")
			return
		}
		since = parsed
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeMembershipJSONError(w, http.StatusInternalServerError, "streaming_unsupported", "Streaming unsupported.")
		return
	}

	if !s.tryAcquireWatcher() {
		w.Header().Set("Retry-After", "1")
		writeMembershipJSONError(w, http.StatusTooManyRequests, "too_many_watchers", ErrTooManyWatchers.Error())
		return
	}
	defer s.activeWatchers.Add(-1)

	ch, err := s.store.Watch(r.Context(), since)
	if err != nil {
		if errors.Is(err, ErrRevisionCompacted) {
			writeMembershipJSONError(w, http.StatusGone, "revision_compacted", ErrRevisionCompacted.Error())
			return
		}
		writeMembershipJSONError(w, http.StatusInternalServerError, "watch_failed", err.Error())
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	keepalive := time.NewTicker(s.keepaliveInterval)
	defer keepalive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-keepalive.C:
			if _, writeErr := io.WriteString(w, ": keepalive\n\n"); writeErr != nil {
				return
			}
			flusher.Flush()
		case ev, more := <-ch:
			if !more {
				return
			}
			data, err := json.Marshal(ev)
			if err != nil {
				return
			}
			if _, writeErr := fmt.Fprintf(w, "data: %s\n\n", data); writeErr != nil {
				return
			}
			flusher.Flush()
		}
	}
}

// HTTPMembershipStoreOption configures HTTPMembershipStore.
type HTTPMembershipStoreOption func(*HTTPMembershipStore)

// WithClientAuthToken sets the Authorization: Bearer <token> sent on every request.
func WithClientAuthToken(token string) HTTPMembershipStoreOption {
	return func(c *HTTPMembershipStore) {
		c.authToken = token
	}
}

// WithRPCTimeout configures the timeout for non-streaming membership RPCs (default 5s).
func WithRPCTimeout(d time.Duration) HTTPMembershipStoreOption {
	return func(c *HTTPMembershipStore) {
		if d > 0 {
			c.rpcClient = &http.Client{Timeout: d}
		}
	}
}

// HTTPMembershipStore implements MembershipStore over HTTP/SSE against an
// HTTPMembershipServer. It uses separate bounded RPC and context-controlled
// watch clients and detects server restarts via X-Membership-Epoch.
type HTTPMembershipStore struct {
	baseURL     string
	authToken   string
	rpcClient   *http.Client
	watchClient *http.Client

	mu    sync.Mutex
	epoch string
}

// NewHTTPMembershipStore creates an HTTPMembershipStore pointing at baseURL.
func NewHTTPMembershipStore(baseURL string, opts ...HTTPMembershipStoreOption) *HTTPMembershipStore {
	c := &HTTPMembershipStore{
		baseURL:     strings.TrimRight(baseURL, "/"),
		rpcClient:   &http.Client{Timeout: defaultHTTPStoreRPCTimeout},
		watchClient: &http.Client{},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

func (c *HTTPMembershipStore) setHeaders(req *http.Request, hasJSONBody bool) {
	if hasJSONBody {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.authToken)
	}
}

func (c *HTTPMembershipStore) checkEpoch(respEpoch string, update bool) error {
	if respEpoch == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.epoch != "" && c.epoch != respEpoch {
		if update {
			c.epoch = respEpoch
			return nil
		}
		return ErrEpochChanged
	}
	if update || c.epoch == "" {
		c.epoch = respEpoch
	}
	return nil
}

func (c *HTTPMembershipStore) mapHTTPError(status int, body []byte) error {
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	msg := strings.TrimSpace(string(body))
	if json.Unmarshal(body, &env) == nil && env.Error.Message != "" {
		msg = env.Error.Message
	}
	switch status {
	case http.StatusBadRequest:
		return fmt.Errorf("%w: %s", ErrInvalidWorker, msg)
	case http.StatusNotFound:
		return ErrWorkerNotFound
	case http.StatusConflict:
		return fmt.Errorf("%w: %s", ErrWorkerDraining, msg)
	case http.StatusGone:
		return ErrRevisionCompacted
	case http.StatusTooManyRequests:
		return fmt.Errorf("%w: %s", ErrTooManyWatchers, msg)
	case http.StatusUnauthorized:
		return fmt.Errorf("membership unauthorized: %s", msg)
	default:
		return fmt.Errorf("membership server returned status %d: %s", status, msg)
	}
}

func (c *HTTPMembershipStore) doRPC(ctx context.Context, method, path string, body any, maxRespBytes int64) (respBody []byte, epoch string, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var reader io.Reader
	hasJSON := false
	if body != nil {
		b, mErr := json.Marshal(body)
		if mErr != nil {
			return nil, "", mErr
		}
		reader = bytes.NewReader(b)
		hasJSON = true
	}

	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return nil, "", err
	}
	c.setHeaders(req, hasJSON)

	resp, err := c.rpcClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	data, err := readBoundedBody(resp.Body, maxRespBytes)
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", c.mapHTTPError(resp.StatusCode, data)
	}
	return data, resp.Header.Get(membershipEpochHeader), nil
}

func memberPath(id string) string {
	return "/v1/membership/members/" + url.PathEscape(id)
}

// Put validates and upserts a member record on the HTTP membership server.
func (c *HTTPMembershipStore) Put(ctx context.Context, record MemberRecord) (uint64, error) {
	if err := validateMemberRecord(record); err != nil {
		return 0, err
	}
	data, epoch, err := c.doRPC(ctx, http.MethodPut, memberPath(record.ID), membershipPutRequest{
		URL:           record.URL,
		MaxConcurrent: record.MaxConcurrent,
		IsMock:        record.IsMock,
		Draining:      record.Draining,
	}, maxMembershipMutRespBytes)
	if err != nil {
		return 0, err
	}
	var out membershipRevisionResponse
	if err := json.Unmarshal(data, &out); err != nil {
		return 0, fmt.Errorf("decode put response: %w", err)
	}
	if epoch == "" {
		epoch = out.Epoch
	}
	if err := c.checkEpoch(epoch, false); err != nil {
		return 0, err
	}
	return out.Revision, nil
}

// SetDraining updates only the administrative drain flag of an existing member.
func (c *HTTPMembershipStore) SetDraining(ctx context.Context, workerID string, draining bool) (uint64, error) {
	data, epoch, err := c.doRPC(ctx, http.MethodPost, memberPath(workerID)+"/drain", membershipDrainRequest{
		Draining: draining,
	}, maxMembershipMutRespBytes)
	if err != nil {
		return 0, err
	}
	var out membershipRevisionResponse
	if err := json.Unmarshal(data, &out); err != nil {
		return 0, fmt.Errorf("decode drain response: %w", err)
	}
	if epoch == "" {
		epoch = out.Epoch
	}
	if err := c.checkEpoch(epoch, false); err != nil {
		return 0, err
	}
	return out.Revision, nil
}

// Delete removes a member record from the HTTP membership server.
func (c *HTTPMembershipStore) Delete(ctx context.Context, workerID string) (uint64, error) {
	data, epoch, err := c.doRPC(ctx, http.MethodDelete, memberPath(workerID), nil, maxMembershipMutRespBytes)
	if err != nil {
		return 0, err
	}
	var out membershipRevisionResponse
	if err := json.Unmarshal(data, &out); err != nil {
		return 0, fmt.Errorf("decode delete response: %w", err)
	}
	if epoch == "" {
		epoch = out.Epoch
	}
	if err := c.checkEpoch(epoch, false); err != nil {
		return 0, err
	}
	return out.Revision, nil
}

// List fetches a consistent membership snapshot and revision.
func (c *HTTPMembershipStore) List(ctx context.Context) ([]MemberRecord, uint64, error) {
	members, rev, _, err := c.ListWithEpoch(ctx)
	return members, rev, err
}

// ListWithEpoch fetches a consistent membership snapshot, revision, and server
// epoch, updating the client's observed epoch upon successful decoding.
func (c *HTTPMembershipStore) ListWithEpoch(ctx context.Context) ([]MemberRecord, uint64, string, error) {
	data, headerEpoch, err := c.doRPC(ctx, http.MethodGet, "/v1/membership/members", nil, maxMembershipListRespBytes)
	if err != nil {
		return nil, 0, "", err
	}
	var out membershipListResponse
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, 0, "", fmt.Errorf("decode list response: %w", err)
	}
	epoch := out.Epoch
	if epoch == "" {
		epoch = headerEpoch
	}
	if epoch != "" {
		c.mu.Lock()
		c.epoch = epoch
		c.mu.Unlock()
	}
	return out.Members, out.Revision, epoch, nil
}

// Watch opens a bounded SSE watch stream starting strictly after sinceRevision.
// It returns ErrRevisionCompacted on HTTP 410 and ErrEpochChanged when the server
// reports a different X-Membership-Epoch than previously observed.
func (c *HTTPMembershipStore) Watch(ctx context.Context, sinceRevision uint64) (<-chan MembershipEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	endpoint := fmt.Sprintf("%s/v1/membership/watch?since=%d", c.baseURL, sinceRevision)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/event-stream")
	c.setHeaders(req, false)

	resp, err := c.watchClient.Do(req)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		data, _ := readBoundedBody(resp.Body, maxMembershipMutRespBytes)
		_ = resp.Body.Close()
		return nil, c.mapHTTPError(resp.StatusCode, data)
	}

	if err := c.checkEpoch(resp.Header.Get(membershipEpochHeader), false); err != nil {
		_ = resp.Body.Close()
		return nil, err
	}

	ch := make(chan MembershipEvent, 64)
	go func() {
		defer close(ch)
		defer resp.Body.Close()
		stopClose := context.AfterFunc(ctx, func() {
			_ = resp.Body.Close()
		})
		defer stopClose()

		reader := bufio.NewReader(resp.Body)
		var dataLines []string
		dataSize := 0

		for {
			line, readErr := readBoundedSSELine(reader, maxMembershipSSEEventBytes)
			if readErr != nil {
				// Drop any incomplete event on EOF or read/size error.
				return
			}

			if line == "" {
				if len(dataLines) == 0 {
					continue
				}
				payload := strings.Join(dataLines, "\n")
				dataLines = dataLines[:0]
				dataSize = 0

				var ev MembershipEvent
				if err := json.Unmarshal([]byte(payload), &ev); err != nil {
					return
				}
				select {
				case ch <- ev:
				case <-ctx.Done():
					return
				}
				continue
			}

			if strings.HasPrefix(line, ":") {
				// Keepalive or comment line; ignore.
				continue
			}
			if strings.HasPrefix(line, "data:") {
				val := strings.TrimPrefix(line, "data:")
				val = strings.TrimPrefix(val, " ")
				dataSize += len(val) + 1
				if dataSize > maxMembershipSSEEventBytes {
					return
				}
				dataLines = append(dataLines, val)
			}
		}
	}()

	return ch, nil
}

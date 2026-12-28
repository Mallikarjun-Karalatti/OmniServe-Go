package test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"omniserve/internal/cluster"
	"omniserve/internal/router"
	"omniserve/internal/telemetry"
)

type gwStatus struct {
	PID         int                        `json:"pid"`
	Revision    uint64                     `json:"revision"`
	SyncError   string                     `json:"sync_error"`
	Members     []telemetry.WorkerSnapshot `json:"members"`
	RouteTarget string                     `json:"route_target"`
}

// TestCrossProcessHelper runs as an isolated OS subprocess for TestCrossProcessMembershipConvergence.
func TestCrossProcessHelper(t *testing.T) {
	role := os.Getenv("OMNISERVE_E2E_ROLE")
	if role == "" {
		return
	}

	switch role {
	case "server":
		listenAddr := os.Getenv("OMNISERVE_LISTEN_ADDR")
		if listenAddr == "" {
			listenAddr = "127.0.0.1:0"
		}
		ln, err := net.Listen("tcp", listenAddr)
		if err != nil {
			fmt.Fprintf(os.Stderr, "listen failed: %v\n", err)
			os.Exit(2)
		}
		srvLogic := cluster.NewHTTPMembershipServer(nil, cluster.WithKeepaliveInterval(100*time.Millisecond))
		httpSrv := &http.Server{Handler: srvLogic, ReadTimeout: 10 * time.Second, WriteTimeout: 0}

		go func() {
			_ = httpSrv.Serve(ln)
		}()

		fmt.Printf("LISTEN http://%s %s\n", ln.Addr().String(), srvLogic.Epoch())

		// Accept control commands on stdin (no HTTP /compact endpoint exposed).
		scanner := bufio.NewScanner(os.Stdin)
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		cmdDone := make(chan struct{})
		go func() {
			defer close(cmdDone)
			for scanner.Scan() {
				line := strings.TrimSpace(scanner.Text())
				if strings.HasPrefix(line, "compact ") {
					revStr := strings.TrimPrefix(line, "compact ")
					if rev, err := strconv.ParseUint(revStr, 10, 64); err == nil {
						srvLogic.Compact(rev)
						fmt.Printf("COMPACTED %d\n", rev)
					}
				} else if line == "quit" {
					return
				}
			}
		}()

		select {
		case <-cmdDone:
		case <-sigCh:
		}
		_ = httpSrv.Close()

	case "gateway":
		storeURL := os.Getenv("OMNISERVE_STORE_URL")
		probeHash, _ := strconv.ParseUint(os.Getenv("OMNISERVE_PROBE_HASH"), 10, 64)

		reg := cluster.NewClusterRegistry(router.NewHashRing(32), telemetry.NewMetricsCollector())
		store := cluster.NewHTTPMembershipStore(storeURL)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := reg.StartMembershipSync(ctx, store); err != nil {
			fmt.Fprintf(os.Stderr, "start sync failed: %v\n", err)
			os.Exit(2)
		}

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			reg.Stop()
			fmt.Fprintf(os.Stderr, "gw listen failed: %v\n", err)
			os.Exit(2)
		}

		mux := http.NewServeMux()
		mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
			var syncErr string
			if err := reg.LastSyncError(); err != nil {
				syncErr = err.Error()
			}
			var (
				rev     uint64
				target  string
				members []telemetry.WorkerSnapshot
			)
			for {
				revBefore := reg.LastAppliedRevision()
				target = ""
				if node, err := reg.SelectWorker(probeHash, "prefix-hash"); err == nil && node != nil {
					target = node.WorkerID
				}
				members = reg.Snapshots()
				revAfter := reg.LastAppliedRevision()
				if revBefore == revAfter {
					rev = revAfter
					break
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(gwStatus{
				PID:         os.Getpid(),
				Revision:    rev,
				SyncError:   syncErr,
				Members:     members,
				RouteTarget: target,
			})
		})
		httpSrv := &http.Server{Handler: mux}
		go func() { _ = httpSrv.Serve(ln) }()

		fmt.Printf("LISTEN http://%s %d\n", ln.Addr().String(), os.Getpid())

		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		<-sigCh
		_ = httpSrv.Close()
		reg.Stop()
	}
}

type subProc struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	url    string
	meta   string
	mu     sync.Mutex
	dead   bool
}

func startSubProc(t *testing.T, role string, extraEnv ...string) *subProc {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrossProcessHelper$")
	cmd.Env = append(os.Environ(), append([]string{"OMNISERVE_E2E_ROLE=" + role}, extraEnv...)...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s subprocess: %v", role, err)
	}

	br := bufio.NewReader(stdout)
	lineCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		line, err := br.ReadString('\n')
		if err != nil {
			errCh <- err
			return
		}
		lineCh <- strings.TrimSpace(line)
	}()

	var line string
	select {
	case line = <-lineCh:
	case err := <-errCh:
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("%s subprocess exited before LISTEN: %v", role, err)
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("timed out waiting for %s subprocess LISTEN line", role)
	}

	parts := strings.Fields(line)
	if len(parts) < 3 || parts[0] != "LISTEN" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("unexpected %s startup line: %q", role, line)
	}

	sp := &subProc{cmd: cmd, stdin: stdin, stdout: br, url: parts[1], meta: parts[2]}
	t.Cleanup(func() { sp.stop() })
	return sp
}

func (s *subProc) stop() {
	s.mu.Lock()
	if s.dead {
		s.mu.Unlock()
		return
	}
	s.dead = true
	s.mu.Unlock()

	_ = s.stdin.Close()
	_ = s.cmd.Process.Kill()
	_ = s.cmd.Wait()
}

func fetchGWStatus(t *testing.T, url string) (gwStatus, error) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url + "/status")
	if err != nil {
		return gwStatus{}, err
	}
	defer resp.Body.Close()
	var st gwStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return gwStatus{}, err
	}
	return st, nil
}

func waitGWConverge(t *testing.T, name, url string, cond func(gwStatus) bool) gwStatus {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var last gwStatus
	for time.Now().Before(deadline) {
		st, err := fetchGWStatus(t, url)
		if err == nil {
			last = st
			if cond(st) {
				return st
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s did not converge; last status=%+v", name, last)
	return last
}

type watchControlProxy struct {
	server     *httptest.Server
	blockWatch atomic.Bool
	got410     atomic.Int64
	listCalls  atomic.Int64
	mu         sync.Mutex
	nextID     uint64
	active     map[uint64]context.CancelFunc
}

func newWatchControlProxy(t *testing.T, targetBase string) *watchControlProxy {
	t.Helper()
	p := &watchControlProxy{
		active: make(map[uint64]context.CancelFunc),
	}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isWatch := r.URL.Path == "/v1/membership/watch"
		if isWatch && p.blockWatch.Load() {
			http.Error(w, "watch paused for test", http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path == "/v1/membership/members" && r.Method == http.MethodGet {
			p.listCalls.Add(1)
		}

		ctx, cancel := context.WithCancel(r.Context())
		if isWatch {
			p.mu.Lock()
			p.nextID++
			id := p.nextID
			p.active[id] = cancel
			p.mu.Unlock()
			defer func() {
				p.mu.Lock()
				delete(p.active, id)
				p.mu.Unlock()
				cancel()
			}()
		} else {
			defer cancel()
		}

		req, err := http.NewRequestWithContext(ctx, r.Method, targetBase+r.URL.RequestURI(), r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()

		if isWatch && resp.StatusCode == http.StatusGone {
			p.got410.Add(1)
		}

		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		fl, canFlush := w.(http.Flusher)
		buf := make([]byte, 4096)
		for {
			n, rErr := resp.Body.Read(buf)
			if n > 0 {
				_, _ = w.Write(buf[:n])
				if canFlush {
					fl.Flush()
				}
			}
			if rErr != nil {
				return
			}
		}
	}))
	t.Cleanup(func() {
		p.dropActiveWatches()
		p.server.CloseClientConnections()
		p.server.Close()
	})
	return p
}

func (p *watchControlProxy) dropActiveWatches() {
	p.mu.Lock()
	for _, cancel := range p.active {
		cancel()
	}
	p.mu.Unlock()
}

func TestCrossProcessMembershipConvergence(t *testing.T) {
	const probeHash = "424242"

	// Process 1: standalone HTTP membership control plane.
	srv := startSubProc(t, "server")
	storeURL := srv.url
	listenAddr := strings.TrimPrefix(storeURL, "http://")
	epoch1 := srv.meta

	// Proxy in front of srv for gw2 so we can deterministically pause gw2's watch
	// behind the compaction watermark and verify real HTTP 410 + List resync.
	gw2Proxy := newWatchControlProxy(t, storeURL)

	// Process 2 & Process 3: independent gateway OS processes.
	gw1 := startSubProc(t, "gateway", "OMNISERVE_STORE_URL="+storeURL, "OMNISERVE_PROBE_HASH="+probeHash)
	gw2 := startSubProc(t, "gateway", "OMNISERVE_STORE_URL="+gw2Proxy.server.URL, "OMNISERVE_PROBE_HASH="+probeHash)
	if gw1.meta == gw2.meta {
		t.Fatalf("expected distinct gateway PIDs, both got %s", gw1.meta)
	}

	store := cluster.NewHTTPMembershipStore(storeURL)

	// Register Worker-1 and Worker-2 from parent process.
	if _, err := store.Put(context.Background(), cluster.MemberRecord{ID: "Worker-1", URL: "http://127.0.0.1:9001", MaxConcurrent: 8}); err != nil {
		t.Fatalf("Put Worker-1 failed: %v", err)
	}
	if _, err := store.Put(context.Background(), cluster.MemberRecord{ID: "Worker-2", URL: "http://127.0.0.1:9002", MaxConcurrent: 8}); err != nil {
		t.Fatalf("Put Worker-2 failed: %v", err)
	}

	st1 := waitGWConverge(t, "gw1", gw1.url, func(s gwStatus) bool { return s.Revision == 2 && len(s.Members) == 2 })
	st2 := waitGWConverge(t, "gw2", gw2.url, func(s gwStatus) bool { return s.Revision == 2 && len(s.Members) == 2 })
	if st1.PID == st2.PID || st1.RouteTarget == "" || st1.RouteTarget != st2.RouteTarget {
		t.Fatalf("expected matching cross-process routing across distinct PIDs: gw1=%+v gw2=%+v", st1, st2)
	}

	// Drain Worker-1 -> both processes mark it draining and route away from it.
	if _, err := store.SetDraining(context.Background(), "Worker-1", true); err != nil {
		t.Fatalf("SetDraining Worker-1 failed: %v", err)
	}
	checkDrained := func(s gwStatus) bool {
		if s.Revision != 3 || s.RouteTarget != "Worker-2" {
			return false
		}
		for _, m := range s.Members {
			if m.ID == "Worker-1" && m.Draining {
				return true
			}
		}
		return false
	}
	waitGWConverge(t, "gw1", gw1.url, checkDrained)
	waitGWConverge(t, "gw2", gw2.url, checkDrained)

	// Delete Worker-1 and perform concurrent updates -> both processes converge cleanly.
	if _, err := store.Delete(context.Background(), "Worker-1"); err != nil {
		t.Fatalf("Delete Worker-1 failed: %v", err)
	}
	var wg sync.WaitGroup
	for i := 3; i <= 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := store.Put(context.Background(), cluster.MemberRecord{
				ID:            fmt.Sprintf("Worker-%d", idx),
				URL:           fmt.Sprintf("http://127.0.0.1:%d", 9000+idx),
				MaxConcurrent: 8,
			})
			if err != nil {
				t.Errorf("concurrent Put Worker-%d failed: %v", idx, err)
			}
		}(i)
	}
	wg.Wait()

	st1 = waitGWConverge(t, "gw1", gw1.url, func(s gwStatus) bool { return s.Revision == 8 && len(s.Members) == 5 })
	st2 = waitGWConverge(t, "gw2", gw2.url, func(s gwStatus) bool { return s.Revision == 8 && len(s.Members) == 5 })
	if st1.RouteTarget != st2.RouteTarget {
		t.Fatalf("expected identical ring placement after concurrent writes: gw1=%s gw2=%s", st1.RouteTarget, st2.RouteTarget)
	}

	// Pause gw2's watch at rev 8, advance server to rev 10, and compact through rev 9
	// so gw2's Watch(since=8) MUST hit HTTP 410 Gone and resync via List.
	listsBefore := gw2Proxy.listCalls.Load()
	gw2Proxy.blockWatch.Store(true)
	gw2Proxy.dropActiveWatches()

	if _, err := store.Put(context.Background(), cluster.MemberRecord{ID: "Worker-7", URL: "http://127.0.0.1:9007", MaxConcurrent: 8}); err != nil {
		t.Fatalf("Put Worker-7 failed: %v", err)
	}
	if _, err := store.Put(context.Background(), cluster.MemberRecord{ID: "Worker-8", URL: "http://127.0.0.1:9008", MaxConcurrent: 8}); err != nil {
		t.Fatalf("Put Worker-8 failed: %v", err)
	}
	if _, err := fmt.Fprintln(srv.stdin, "compact 9"); err != nil {
		t.Fatalf("send compact command: %v", err)
	}
	line, err := srv.stdout.ReadString('\n')
	if err != nil || !strings.HasPrefix(strings.TrimSpace(line), "COMPACTED 9") {
		t.Fatalf("expected COMPACTED 9 ack, got %q err=%v", line, err)
	}

	// gw1 stayed live and receives rev 9 & 10 incrementally.
	waitGWConverge(t, "gw1", gw1.url, func(s gwStatus) bool { return s.Revision == 10 && len(s.Members) == 7 })

	// Resume gw2: it reconnects with since=8, receives HTTP 410, calls List, and converges to rev 10.
	gw2Proxy.blockWatch.Store(false)
	waitGWConverge(t, "gw2", gw2.url, func(s gwStatus) bool { return s.Revision == 10 && len(s.Members) == 7 })
	if gw2Proxy.got410.Load() < 1 {
		t.Fatalf("expected gw2 to receive HTTP 410 Gone after compaction, got %d", gw2Proxy.got410.Load())
	}
	if gw2Proxy.listCalls.Load() <= listsBefore {
		t.Fatalf("expected gw2 to perform a full List resync after 410: before=%d after=%d",
			listsBefore, gw2Proxy.listCalls.Load())
	}

	// Server restart with same address, NEW epoch, and LOWER revision (rev 1 < 9)!
	srv.stop()
	srvRestarted := startSubProc(t, "server", "OMNISERVE_LISTEN_ADDR="+listenAddr)
	if srvRestarted.meta == epoch1 {
		t.Fatalf("expected new epoch after restart, got identical %q", epoch1)
	}
	restartedStore := cluster.NewHTTPMembershipStore(storeURL)
	if _, err := restartedStore.Put(context.Background(), cluster.MemberRecord{
		ID:            "Worker-PostRestart",
		URL:           "http://127.0.0.1:9900",
		MaxConcurrent: 16,
	}); err != nil {
		t.Fatalf("post-restart Put failed: %v", err)
	}

	checkPostRestart := func(s gwStatus) bool {
		return s.Revision == 1 && len(s.Members) == 1 && s.Members[0].ID == "Worker-PostRestart" && s.RouteTarget == "Worker-PostRestart"
	}
	waitGWConverge(t, "gw1", gw1.url, checkPostRestart)
	waitGWConverge(t, "gw2", gw2.url, checkPostRestart)
}

package runtime

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

func podmanSocket() string {
	if os.Getuid() == 0 {
		return "/run/podman/podman.sock"
	}
	return fmt.Sprintf("/run/user/%d/podman/podman.sock", os.Getuid())
}

var engines = map[string]string{"DOCKER_HOST": "/var/run/docker.sock", "CONTAINER_HOST": podmanSocket()}

func engineEnv(p *plan) {
	// A host engine would let a sandboxed command bypass its filesystem policy.
	if p.Policy.Sandbox {
		return
	}
	for _, m := range p.Members {
		for _, entry := range m.Env {
			key, _, _ := strings.Cut(entry, "=")
			if key == "DOCKER_CONTEXT" || engines[key] != "" {
				p.ExternalEngine = true
				return
			}
		}
	}
	for _, socket := range engines {
		if isSocket(socket) {
			p.EngineDir = "/tmp/mc-" + rand.Text()
			return
		}
	}
}

func isSocket(path string) bool {
	f, err := os.Lstat(path)
	return err == nil && f.Mode()&os.ModeSocket != 0
}

// Set the endpoint inside the launcher only after the supervisor has bound
// it. On setup failure leave the client's own default entirely untouched.
func useEngines(p *plan) {
	if p.EngineDir == "" || p.Policy.Sandbox {
		return
	}
	for key, socket := range engines {
		path := filepath.Join(p.EngineDir, filepath.Base(socket))
		if !isSocket(path) {
			continue
		}
		for i := range p.Members {
			p.Members[i].Env = append(p.Members[i].Env, key+"=unix://"+path)
		}
	}
}

// The supervisor survives worker upgrades. Keep the proof there, never
// in a client-writable file or a label another client could reproduce.
type engineLedger struct {
	IDs     []string
	Unknown bool
}
type engineProxy struct {
	upstream string
	listener net.Listener
	mu       sync.Mutex
	ledger   engineLedger
}

var createPath = regexp.MustCompile("^/(v[0-9]+[.][0-9]+([.][0-9]+)?/)?(libpod/)?containers/create$")
var fullID = regexp.MustCompile("^[0-9a-f]{64}$")

func (e *engineProxy) incomplete() {
	e.mu.Lock()
	e.ledger.Unknown = true
	e.mu.Unlock()
}

func (e *engineProxy) observe(r *http.Response) error {
	path := r.Request.URL.Path
	if r.StatusCode >= 500 || strings.HasSuffix(path, "/build") || strings.HasSuffix(path, "/session") {
		e.incomplete()
	}
	if r.Request.Method != "POST" || !createPath.MatchString(path) || r.StatusCode != http.StatusCreated {
		return nil
	}
	data, err := io.ReadAll(r.Body)
	r.Body.Close()
	r.Body = io.NopCloser(bytes.NewReader(data))
	var result struct{ ID string }
	e.mu.Lock()
	defer e.mu.Unlock()
	if err != nil || json.Unmarshal(data, &result) != nil || !fullID.MatchString(result.ID) {
		e.ledger.Unknown = true
	} else if !slices.Contains(e.ledger.IDs, result.ID) {
		e.ledger.IDs = append(e.ledger.IDs, result.ID)
	}
	return err
}

func enginePeer(c net.Conn) int {
	raw, err := c.(*net.UnixConn).SyscallConn()
	if err != nil {
		return 0
	}
	var pid int
	raw.Control(func(fd uintptr) {
		u, err := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		if err == nil {
			pid = int(u.Pid)
		}
	})
	return pid
}

func (e *engineProxy) serve() {
	l, upstream := e.listener, e.upstream
	tr := &http.Transport{DisableCompression: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", upstream)
	}}
	proxy := httputil.ReverseProxy{Transport: tr, Rewrite: func(r *httputil.ProxyRequest) {
		r.Out.URL.Scheme, r.Out.URL.Host = "http", "localhost"
	}, ModifyResponse: e.observe, ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
		e.incomplete()
		http.Error(w, "engine unavailable", http.StatusBadGateway)
	}}
	var first sync.Once
	type member struct{}
	server := http.Server{ConnContext: func(ctx context.Context, c net.Conn) context.Context {
		pid := enginePeer(c)
		sid, err := unix.Getsid(pid)
		return context.WithValue(ctx, member{}, pid > 0 && err == nil && sid == os.Getpid())
	}, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && r.URL.Path == "/myce/ledger" {
			e.mu.Lock()
			data, _ := json.Marshal(e.ledger)
			e.mu.Unlock()
			w.Write(data)
			return
		}
		if r.Context().Value(member{}) != true {
			http.Error(w, "outside attempt", http.StatusForbidden)
			return
		}
		// Publish only a hint to start sampling. It never supplies identity.
		first.Do(func() { os.Link(l.Addr().String(), l.Addr().String()+".active") })
		proxy.ServeHTTP(w, r)
	})}
	server.Serve(l)
}

func superviseEngines(p *plan, log io.Writer) func() {
	if p.EngineDir == "" || os.Mkdir(p.EngineDir, 0700) != nil {
		return func() {}
	}
	var proxies []*engineProxy
	var release []func()
	for _, upstream := range engines {
		if !isSocket(upstream) {
			continue
		}
		l, err := net.Listen("unix", filepath.Join(p.EngineDir, filepath.Base(upstream)))
		if err == nil {
			e := &engineProxy{upstream: upstream, listener: l}
			proxies = append(proxies, e)
			go e.serve()
			if p.KernelGroup && p.ordinaryCPU() {
				release = append(release, e.followCPU(log))
			}
		} else {
			fmt.Fprintln(log, "mycelium: container accounting fallback to the engine socket")
		}
	}
	return sync.OnceFunc(func() {
		for _, stop := range release {
			stop()
		}
		for _, e := range proxies {
			e.listener.Close()
			os.Remove(e.listener.Addr().String() + ".active")
			e.mu.Lock()
			ids := slices.Clone(e.ledger.IDs)
			e.mu.Unlock()
			for _, id := range ids {
				reportContainer(e.upstream, id, log)
			}
		}
		os.Remove(p.EngineDir)
	})
}

// A worker must reach the exact live supervisor, including after adoption.
func engineGet(p *process, path, url string, timeout time.Duration, result any) error {
	return engineRequest(p, path, url, timeout, nil, result)
}

func engineRequest(p *process, path, url string, timeout time.Duration, body io.Reader, result any) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	tr := &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
		if err == nil && p != nil && (enginePeer(c) != p.leader || !p.LiveTree()) {
			c.Close()
			return nil, fmt.Errorf("engine ledger has a different supervisor")
		}
		return c, err
	}}
	method := "GET"
	if body != nil {
		method = "POST"
	}
	req, _ := http.NewRequestWithContext(ctx, method, "http://localhost"+url, body)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	r, err := tr.RoundTrip(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	if r.StatusCode == 404 {
		return os.ErrNotExist
	}
	if r.StatusCode != http.StatusOK {
		return fmt.Errorf("engine returned %s", r.Status)
	}
	if result == nil {
		return nil
	}
	return json.NewDecoder(r.Body).Decode(result)
}

func engineGroup(id string, podman bool) *cgroupGroup {
	dirs := []string{"system.slice/docker-" + id + ".scope", "docker/" + id}
	if podman {
		uid := os.Getuid()
		parent := fmt.Sprintf("user.slice/user-%d.slice/user@%d.service/user.slice", uid, uid)
		if uid == 0 {
			parent = "machine.slice"
		}
		dirs = []string{parent + "/libpod-" + id + ".scope"}
	}
	for _, dir := range dirs {
		path := filepath.Join(cgroupRoot, dir)
		if _, err := os.Stat(path); err == nil {
			return &cgroupGroup{path: path}
		}
	}
	return nil
}

func (p *process) addContainers(u *usage, pids *[]int) (string, bool) {
	if p.plan.ExternalEngine {
		return "External container engine is outside job accounting", true
	}
	if p.plan.EngineDir == "" {
		return "", false
	}
	unknown := false
	n := 0
	for _, upstream := range engines {
		name := filepath.Base(upstream)
		path := filepath.Join(p.plan.EngineDir, name)
		if _, err := os.Lstat(path + ".active"); err != nil {
			unknown = unknown || !isSocket(path) && isSocket(upstream)
			continue
		}
		var ledger engineLedger
		err := engineGet(p, path, "/myce/ledger", 50*time.Millisecond, &ledger)
		unknown = unknown || err != nil || ledger.Unknown
		for _, id := range ledger.IDs {
			g := engineGroup(id, name == "podman.sock")
			if g == nil {
				unknown = true
				continue
			}
			members, err := g.members()
			v, readErr := g.usage()
			if err != nil || readErr != nil {
				unknown = true
				continue
			}
			n++
			*pids = append(*pids, members...)
			u.ram = contract.AddBytes(u.ram, v.ram)
			u.cpu += v.cpu
			if u.containerWait == nil {
				u.containerWait = make(map[string]time.Duration)
			}
			u.containerWait[id] = v.waited
			if d := v.disk; d != nil {
				if u.disk == nil {
					u.disk = &contract.DiskUse{}
				}
				u.disk.ReadBytes += d.ReadBytes
				u.disk.WriteBytes += d.WriteBytes
				u.disk.Reads += d.Reads
				u.disk.Writes += d.Writes
				u.disk.StallSeconds += d.StallSeconds
			}
		}
	}
	if !unknown || n > 0 {
		p.countContainers(n)
	}
	if unknown {
		return "Unverified container or build work counts as outside use", true
	}
	if n > 0 {
		return fmt.Sprintf("Job containers: %d", n), false
	}
	return "", false
}

// Detaching from a CLI is common for job-local services. The supervisor does
// not stop containers because leaving a service running may be intentional.
// It reports proven leftovers by querying the exact ID from the ledger.
func reportContainer(socket, id string, log io.Writer) {
	var info struct {
		ID, Name string
		State    struct{ Running bool }
	}
	err := engineGet(nil, socket, "/v1.44/containers/"+id+"/json", 2*time.Second, &info)
	if err == os.ErrNotExist {
		return
	}
	if err != nil || info.ID != id {
		fmt.Fprintln(log, "mycelium: cannot confirm leftover container", id[:12])
		return
	}
	if info.State.Running {
		fmt.Fprintln(log, "mycelium: left container", strings.TrimPrefix(info.Name, "/"), "running")
	}
}

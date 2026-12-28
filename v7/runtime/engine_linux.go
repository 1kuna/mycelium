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
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

const dockerSocket = "/var/run/docker.sock"

func podmanSocket() string {
	if os.Getuid() == 0 {
		return "/run/podman/podman.sock"
	}
	return fmt.Sprintf("/run/user/%d/podman/podman.sock", os.Getuid())
}

func engineEnv(p *plan) {
	// A host engine would let a sandboxed command bypass its filesystem policy.
	if p.Policy.Sandbox {
		return
	}
	custom := slices.ContainsFunc(p.Members, func(m member) bool {
		return slices.ContainsFunc(m.Env, func(s string) bool {
			return strings.HasPrefix(s, "DOCKER_HOST=") || strings.HasPrefix(s, "DOCKER_CONTEXT=") || strings.HasPrefix(s, "CONTAINER_HOST=")
		})
	})
	if custom {
		p.ExternalEngine = true
		return
	}
	for _, socket := range []string{dockerSocket, podmanSocket()} {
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
	for key, socket := range map[string]string{"DOCKER_HOST": dockerSocket, "CONTAINER_HOST": podmanSocket()} {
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
	mu       sync.Mutex
	ledger   engineLedger
}

var createPath = regexp.MustCompile("^/(v[0-9]+[.][0-9]+([.][0-9]+)?/)?(libpod/)?containers/create$")
var fullID = regexp.MustCompile("^[0-9a-f]{64}$")

func (e *engineProxy) observe(r *http.Response) error {
	req := r.Request
	if req.Method != "POST" {
		return nil
	}
	path := req.URL.Path
	if strings.HasSuffix(path, "/build") || strings.HasSuffix(path, "/session") {
		e.mu.Lock()
		e.ledger.Unknown = true // shared builder, no proof for its executors
		e.mu.Unlock()
	}
	if !createPath.MatchString(path) || r.StatusCode != http.StatusCreated {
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

func (e *engineProxy) serve(l net.Listener, upstream string) {
	tr := &http.Transport{DisableCompression: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", upstream)
	}}
	proxy := httputil.ReverseProxy{Transport: tr, Rewrite: func(r *httputil.ProxyRequest) {
		r.Out.URL.Scheme = "http"
		r.Out.URL.Host = "localhost"
	}, ModifyResponse: e.observe}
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
	if p.Policy.Sandbox || p.EngineDir == "" || os.Mkdir(p.EngineDir, 0700) != nil {
		return func() {}
	}
	var listeners []net.Listener
	var proxies []*engineProxy
	for _, upstream := range []string{dockerSocket, podmanSocket()} {
		if f, err := os.Stat(upstream); err != nil || f.Mode()&os.ModeSocket == 0 {
			continue
		}
		l, err := net.Listen("unix", filepath.Join(p.EngineDir, filepath.Base(upstream)))
		if err == nil {
			listeners = append(listeners, l)
			e := &engineProxy{upstream: upstream}
			proxies = append(proxies, e)
			go e.serve(l, upstream)
		} else {
			_ = os.WriteFile(filepath.Join(p.EngineDir, "fallback"), []byte("engine socket unavailable\n"), 0600)
			fmt.Fprintln(log, "mycelium: container accounting fallback to the engine socket")
		}
	}
	return func() {
		for _, l := range listeners {
			l.Close()
			os.Remove(l.Addr().String() + ".active")
		}
		for _, e := range proxies {
			e.mu.Lock()
			ids := slices.Clone(e.ledger.IDs)
			e.mu.Unlock()
			for _, id := range ids {
				endContainer(e.upstream, id, log)
			}
		}
		os.Remove(p.EngineDir)
	}
}

// Only read the ledger from the exact live supervisor, also after Adopt.
func (p *process) ledger(path string) (engineLedger, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	tr := &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
		if err == nil && (enginePeer(c) != p.leader || !p.LiveTree()) {
			c.Close()
			return nil, fmt.Errorf("engine ledger has a different supervisor")
		}
		return c, err
	}}
	req, _ := http.NewRequestWithContext(ctx, "GET", "http://localhost/myce/ledger", nil)
	r, err := tr.RoundTrip(req)
	if err != nil {
		return engineLedger{}, err
	}
	defer r.Body.Close()
	var ledger engineLedger
	err = json.NewDecoder(r.Body).Decode(&ledger)
	return ledger, err
}

func engineGroup(id string, podman bool) *cgroupGroup {
	if !fullID.MatchString(id) {
		return nil
	}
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

func (p *process) addContainers(u *usage, pids *[]int) string {
	if p.plan.ExternalEngine {
		return "External container engine is outside job accounting"
	}
	if p.plan.EngineDir == "" {
		return ""
	}
	if _, err := os.Stat(filepath.Join(p.plan.EngineDir, "fallback")); err == nil {
		return "Container accounting fallback to the engine socket"
	}
	unknown := false
	n := 0
	for _, upstream := range []string{dockerSocket, podmanSocket()} {
		name := filepath.Base(upstream)
		path := filepath.Join(p.plan.EngineDir, name)
		if _, err := os.Lstat(path + ".active"); err != nil {
			if !isSocket(path) && isSocket(upstream) {
				unknown = true
			}
			continue
		}
		ledger, err := p.ledger(path)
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
	if unknown {
		return "Unverified container or build work counts as outside use"
	}
	if n > 0 {
		if n == 1 {
			return "Counting one job container"
		}
		return fmt.Sprintf("Counting %d job containers", n)
	}
	return ""
}

// Detaching from a CLI is common for job-local services. A restart policy
// explicitly asks the engine to keep the service alive beyond the command.
// Never stop via a name (even a full ID can become another container's name).
func endContainer(socket, id string, log io.Writer) {
	g := engineGroup(id, socket == podmanSocket())
	if g == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	tr := &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}
	req, _ := http.NewRequestWithContext(ctx, "GET", "http://localhost/v1.44/containers/"+id+"/json", nil)
	r, err := tr.RoundTrip(req)
	if err != nil {
		fmt.Fprintln(log, "mycelium: cannot confirm leftover container", id[:12])
		return
	}
	defer r.Body.Close()
	var info struct {
		ID         string
		State      struct{ Pid int }
		HostConfig struct{ RestartPolicy struct{ Name string } }
	}
	if r.StatusCode != 200 || json.NewDecoder(r.Body).Decode(&info) != nil || info.ID != id || info.State.Pid <= 0 {
		fmt.Fprintln(log, "mycelium: cannot confirm leftover container", id[:12])
		return
	}
	if policy := info.HostConfig.RestartPolicy.Name; policy != "" && policy != "no" {
		fmt.Fprintln(log, "mycelium: leaving container with restart policy", id[:12])
		return
	}
	pid := info.State.Pid
	birth, err := birthOf(pid)
	if err == nil {
		err = signalMember(g, pid, birth, syscall.SIGTERM)
	}
	if err != nil {
		fmt.Fprintln(log, "mycelium: could not stop leftover container", id[:12], err)
		return
	}
	fmt.Fprintln(log, "mycelium: requested shutdown of leftover container", id[:12])
}

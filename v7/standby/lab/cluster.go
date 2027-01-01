//go:build linux || darwin

package main

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"hash/crc32"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// cluster is a few machines on one Linux computer: each has its own network
// address, its own disk and one node process that restarts when it exits.
type cluster struct {
	root, silence, trailing string
	lossy, plain            bool
	m                       []*machine
}

type machine struct {
	c       *cluster
	i       int
	mu      sync.Mutex
	on      bool
	node    *exec.Cmd
	disk    *exec.Cmd
	started int
}

func sh(format string, args ...any) error {
	line := fmt.Sprintf(format, args...)
	out, err := exec.Command("sh", "-c", line).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s: %w: %s", line, err, out)
	}
	return nil
}

// isolate runs the rest in private network and mount namespaces.
func isolate() {
	if os.Getenv("LAB_INSIDE") != "" {
		return
	}
	exe, err := os.Executable()
	must(err)
	c := exec.Command("unshare", append([]string{"-Urnm", "--kill-child", exe}, os.Args[1:]...)...)
	c.Env = append(os.Environ(), "LAB_INSIDE=1")
	c.Stdout, c.Stderr = os.Stdout, os.Stderr
	if err := c.Run(); err != nil {
		log.Fatal(err)
	}
	os.Exit(0)
}

func newCluster(root string, n int, delay string) *cluster {
	c := &cluster{root: root, silence: "2s", trailing: "2048"}
	must(sh("mount -t tmpfs tmpfs /run && mkdir -p /run/netns && ip link set lo up && ip link add br0 type bridge && ip addr add 10.9.0.254/24 dev br0 && ip link set br0 up"))
	for i := range n {
		must(sh("ip netns add n%[1]d && ip link add v%[1]d type veth peer name e0 netns n%[1]d && ip link set v%[1]d master br0 up && nsenter --net=/run/netns/n%[1]d sh -c 'ip addr add 10.9.0.%[2]d/24 dev e0 && ip link set e0 up && ip link set lo up' && tc qdisc add dev v%[1]d clsact", i, i+1))
		if delay != "" {
			must(sh("tc qdisc add dev v%d root netem delay %s limit 100000", i, delay))
		}
		c.m = append(c.m, &machine{c: c, i: i})
	}
	must(self(filepath.Join(root, "log"), "identity", "-out", filepath.Join(root, "identity")).Run())
	return c
}

func (m *machine) ip() string   { return fmt.Sprintf("10.9.0.%d", m.i+1) }
func (m *machine) http() string { return m.ip() + ":7331" }
func (m *machine) dir() string {
	if m.c.lossy {
		return filepath.Join(m.c.root, fmt.Sprintf("m%d", m.i))
	}
	return m.behind()
}
func (m *machine) behind() string { return filepath.Join(m.c.root, fmt.Sprintf("d%d", m.i)) }
func (m *machine) log() string    { return filepath.Join(m.c.root, fmt.Sprintf("n%d.log", m.i)) }

func (m *machine) power() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.c.lossy {
		sh("umount -l %s", m.dir())
		m.disk = self(m.log(), "fuse", "-behind", m.behind(), "-mount", m.dir())
		must(m.disk.Start())
		for exec.Command("mountpoint", "-q", m.dir()).Run() != nil {
			time.Sleep(5 * time.Millisecond)
		}
	}
	m.on = true
	m.boot()
}

func (m *machine) boot() {
	args := []string{"node", "-dir", m.dir(), "-http", m.http(), "-id", fmt.Sprintf("n%d", m.i), "-silence", m.c.silence, "-trailing", m.c.trailing,
		"-joining", ":7332", "-seats", strings.ReplaceAll(strings.Join(m.c.addresses(), ","), ":7331", ":7332"), "-identity", filepath.Join(m.c.root, "identity")}
	if m.i == 0 {
		args = append(args, "-seed")
	}
	if m.c.plain {
		args = append(args, "-plain")
	}
	inner := self(m.log(), args...)
	cmd := exec.Command("nsenter", append([]string{fmt.Sprintf("--net=/run/netns/n%d", m.i)}, inner.Args...)...)
	cmd.Stdout, cmd.Stderr = inner.Stdout, inner.Stderr
	cmd.Env = append(os.Environ(), "HOME="+m.c.root)
	must(cmd.Start())
	m.node = cmd
	m.started++
	disk := m.disk
	go func() {
		cmd.Wait()
		time.Sleep(100 * time.Millisecond) // a service manager
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.on && m.disk == disk && m.node == cmd {
			m.boot()
		}
	}()
}

// cut is a power cut: the disk stops first, so nothing the process still says
// can rest on a write that was lost.
func (m *machine) cut() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.on = false
	if m.disk != nil {
		m.disk.Process.Signal(syscall.SIGTERM)
	}
	m.node.Process.Signal(syscall.SIGCONT)
	m.node.Process.Kill()
	if m.disk != nil {
		m.disk.Wait()
	}
}

type nodeState struct {
	ID, State string
	Votes     []string
	Applied   uint64
	Last      uint64
	Term      uint64
	Entries   uint64
	Bytes     uint64
}

func (m *machine) state() (s nodeState) {
	c := http.Client{Timeout: 500 * time.Millisecond}
	if resp, err := c.Get("http://" + m.http() + "/lab/state"); err == nil {
		json.NewDecoder(resp.Body).Decode(&s)
		resp.Body.Close()
	}
	return s
}

// tell says what every member thinks, once the queue stands still.
func (c *cluster) tell() {
	for _, m := range c.m {
		log.Printf("%s: %s", m.name(), get("http://"+m.http()+"/lab/state"))
	}
}

func (c *cluster) leader() *machine {
	for start := time.Now(); ; {
		if time.Since(start) > 3*time.Minute {
			c.tell()
			log.Fatal("WRONG nobody leads")
		}
		var best *machine
		var term uint64
		for _, m := range c.m {
			if s := m.state(); s.State == "Leader" && s.Term > term {
				best, term = m, s.Term
			}
		}
		if best != nil {
			return best
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *cluster) addresses() (out []string) {
	for _, m := range c.m {
		out = append(out, m.http())
	}
	return out
}

func (c *cluster) logs() (out []string) {
	for _, m := range c.m {
		out = append(out, m.log())
	}
	return out
}

func (c *cluster) serving() {
	for start := time.Now(); ; {
		if time.Since(start) > 3*time.Minute {
			c.tell()
			log.Fatal("WRONG nobody serves the queue")
		}
		for _, m := range c.m {
			if resp, err := http.Get("http://" + m.http() + "/api/ping"); err == nil {
				resp.Body.Close()
				if resp.StatusCode != http.StatusMisdirectedRequest {
					return
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (c *cluster) start() {
	c.m[0].power()
	c.serving()
	for _, m := range c.m[1:] {
		m.power()
	}
	c.whole()
}

// whole waits until every member could take over.
func (c *cluster) whole() bool {
	for start := time.Now(); time.Since(start) < 5*time.Minute; time.Sleep(200 * time.Millisecond) {
		if len(c.leader().state().Votes) == len(c.m) {
			log.Printf("every member votes after %s", time.Since(start).Round(time.Millisecond))
			return true
		}
	}
	return false
}

// name is what the queue calls it.
func (m *machine) name() string { return fmt.Sprintf("n%d", m.i) }

// never rules machines out as members.
func (l *load) never(names ...string) {
	yaml := "version: 1\nqueue:\n  never: [" + strings.Join(names, ", ") + "]\n"
	for { // again if the reply to an update that went through was lost
		var p contract.PolicyDocument
		err := l.call("policy", contract.RoutePolicyGet, nil, &p)
		if err == nil && p.YAML != yaml {
			err = l.call("policy", contract.RoutePolicySet, contract.PolicyUpdate{ExpectedRevision: &p.Revision, YAML: yaml}, nil)
		} else if err == nil {
			return
		}
		if err != nil {
			log.Printf("policy: %v", err)
			time.Sleep(200 * time.Millisecond)
		}
	}
}

// twoLeft has the queue run away from home with only the home beside it, and
// wants the home to have its vote after do.
func (c *cluster) twoLeft(l *load, lead, a, b *machine, do func(away, home *machine)) {
	home, away := c.m[0], lead
	for start := time.Now(); away == home; away = c.leader() {
		if time.Since(start) > 3*time.Minute {
			c.tell()
			log.Fatal("WRONG the queue can't be moved")
		}
		get("http://" + home.http() + "/lab/move")
		time.Sleep(3 * time.Second)
		c.serving()
	}
	third := slices.IndexFunc(c.m, func(m *machine) bool { return m != home && m != away })
	l.never(c.m[third].name())
	time.Sleep(10 * time.Second)
	do(away, home)
	for start := time.Now(); ; time.Sleep(200 * time.Millisecond) {
		if s := c.leader().state(); len(s.Votes) == 2 && slices.Contains(s.Votes, home.name()) || c.leader() == home {
			log.Printf("home votes after %s", time.Since(start).Round(time.Millisecond))
			break
		}
		if time.Since(start) > 90*time.Second {
			c.tell()
			l.say("home has no vote again")
			break
		}
	}
	l.never()
	if !c.whole() {
		c.tell()
		l.say("%s never holds a copy again", c.m[third].name())
	}
}

// spoil changes every page but the first of a member's copy, since the log mends
// some. With sums, the member's own check finds nothing.
func spoil(dir string, sums bool) {
	name := copied(dir)
	pages, err := os.ReadFile(name)
	must(err)
	at := filepath.Join(filepath.Dir(name), "base") // a line of JSON, each page's checksum, and one of all that
	base, err := os.ReadFile(at)
	must(err)
	table := crc32.MakeTable(crc32.Castagnoli)
	first := bytes.IndexByte(base, '\n') + 1
	for no := 1; no < min(len(pages)/4096, (len(base)-first)/4-1); no++ {
		page := pages[no*4096 : (no+1)*4096]
		copy(page[4000:], "what the queue never wrote")
		binary.LittleEndian.PutUint32(base[first+no*4:], crc32.Checksum(page, table))
	}
	must(os.WriteFile(name, pages, 0o600))
	if sums {
		end := len(base) - 4
		binary.LittleEndian.PutUint32(base[end:], crc32.Checksum(base[:end], table))
		must(os.WriteFile(at, base, 0o600))
	}
}

// restarts kills today's queue at any moment of its start after a crash, the
// check of the database and the first checkpoint included.
func restarts(fs *flag.FlagSet, args []string) error {
	root, db := fs.String("root", "", ""), fs.String("db", "", "generated queue.db")
	n, within := fs.Int("n", 20, ""), fs.Duration("within", 12*time.Second, "kill this long after a start at most")
	fs.Parse(args)
	isolate()
	c := newCluster(*root, 1, "")
	c.plain = true
	must(sh("mkdir -p %[1]s/d0/queue && mv %[2]s %[1]s/d0/queue/queue.db", *root, *db))
	m := c.m[0]
	m.power()
	c.serving()
	l := newLoad(c.addresses())
	l.workers, l.every, l.submits, l.timeout = 20, 100*time.Millisecond, 20*time.Millisecond, time.Second
	l.run()
	time.Sleep(5 * time.Second)
	kills := 0
	for i := range *n {
		kill := func() {
			m.mu.Lock()
			m.node.Process.Kill()
			m.mu.Unlock()
			kills++
			time.Sleep(200 * time.Millisecond)
		}
		kill()
		for range 1 + i%3 {
			time.Sleep(rand.N(*within))
			kill()
		}
		start := time.Now()
		c.serving()
		took := time.Since(start).Round(time.Millisecond)
		time.Sleep(rand.N(2 * time.Second))
		jobs, results := l.check()
		log.Printf("round %d: opened after %s, checked %d jobs and %d results, wrong %d", i+1, took, jobs, results, len(l.wrong))
	}
	jobs, results := l.check()
	close(l.stop)
	l.wg.Wait()
	c.stop()
	fmt.Printf("%d kills, %d confirmed submissions, %d confirmed results, wrong %d\n", kills, jobs, results, len(l.wrong))
	if len(l.wrong) != 0 {
		os.Exit(1)
	}
	return nil
}

func (c *cluster) stop() {
	for _, m := range c.m {
		if m.on {
			m.cut()
		}
		if c.lossy {
			sh("umount -l %s", m.dir())
		}
	}
}

// block silently drops what from sends to to.
func (c *cluster) block(from, to *machine) {
	must(sh("tc filter add dev v%d ingress protocol ip u32 match ip dst %s/32 action drop", from.i, to.ip()))
}

func (c *cluster) heal() {
	for _, m := range c.m {
		must(sh("tc filter del dev v%d ingress; ip link set v%d up", m.i, m.i))
	}
}

// slowTakeover cuts the leader and keeps it down until a standby can serve.
// Both survivors have the same limited flush rate. The writers use those same
// simulated disks and keep flushing until the new leader is up.
func (c *cluster) slowTakeover(l *load, lead, a, b *machine, busy bool) {
	stop := make(chan struct{})
	var writers sync.WaitGroup
	for _, m := range []*machine{a, b} {
		must(os.WriteFile(filepath.Join(m.behind(), ".slow-sync"), nil, 0o600))
		if busy {
			ready := make(chan struct{})
			writers.Go(func() {
				path := filepath.Join(m.dir(), "competing-write")
				f, err := os.Create(path)
				must(err)
				data := make([]byte, 1<<20)
				writes := 0
				for {
					_, err := f.WriteAt(data, 0)
					must(err)
					must(f.Sync())
					writes++
					if writes == 1 {
						close(ready)
					}
					select {
					case <-stop:
						must(f.Close())
						must(os.Remove(path))
						log.Printf("%s completed %d competing writes", m.name(), writes)
						return
					default:
					}
				}
			})
			<-ready
		}
	}
	start := time.Now()
	lead.cut()
	// A competing writer shares the same throughput as the copy. Allow for
	// both the copy and any preceding catch-up without extending the watchdog.
	if !l.awaitSubmissions(4 * time.Minute) {
		c.tell()
		log.Fatal("WRONG no submissions confirmed with the old leader off")
	}
	log.Printf("survivor confirmed submissions with the old leader off after %s", time.Since(start).Round(time.Millisecond))
	close(stop)
	writers.Wait()
	for _, m := range []*machine{a, b} {
		must(os.Remove(filepath.Join(m.behind(), ".slow-sync")))
	}
	lead.power()
}

// bench measures the same load on today's queue and on the replicated one.
func bench(fs *flag.FlagSet, args []string) error {
	root, db := fs.String("root", "", ""), fs.String("db", "", "generated queue.db")
	delay, d := fs.String("delay", "", "one way, such as 0.2ms"), fs.Duration("for", time.Minute, "")
	modes, workers := fs.String("modes", "plain,standby", ""), fs.Int("workers", 20, "")
	fails := fs.Int("fails", 5, "takeovers to time")
	silence, profile := fs.String("silence", "2s", ""), fs.Duration("profile", 0, "how much of the first takeover to profile, on both that are left")
	fs.Parse(args)
	isolate()
	c := newCluster(*root, 3, *delay)
	c.silence = *silence
	for _, mode := range strings.Split(*modes, ",") {
		must(sh("rm -rf %[1]s/d0 %[1]s/d1 %[1]s/d2 && mkdir -p %[1]s/d0/queue && cp --reflink=auto %[2]s %[1]s/d0/queue/queue.db && sync %[1]s/d0/queue/queue.db", *root, *db))
		c.plain = mode == "plain"
		nodes := c.addresses()
		if c.plain || mode == "alone" { // alone: a log without copies
			c.m[0].power()
			c.serving()
			nodes = nodes[:1]
		} else {
			c.start()
		}
		l := newLoad(nodes)
		l.workers, l.every, l.submits, l.timeout = *workers, time.Second, 200*time.Millisecond, 30*time.Second
		l.run()
		time.Sleep(15 * time.Second)
		l.reset()
		before := c.m[0].state()
		time.Sleep(*d)
		after := c.m[0].state()
		fmt.Printf("== %s, one-way delay %q, %d workers\n%s", mode, *delay, *workers, l.report())
		if !c.plain {
			n := max(after.Entries-before.Entries, 1)
			fmt.Printf("  shipped %.1f entries/s, %.1f KB each\n", float64(n)/d.Seconds(), float64(after.Bytes-before.Bytes)/float64(n)/1e3)
			l.timeout = time.Second
			var took, moves []time.Duration
			for i := range *fails * 2 {
				old := c.leader()
				l.reset()
				if i%2 == 0 {
					old.cut()
					for _, m := range c.m {
						if i == 0 && *profile > 0 && m != old {
							go func() {
								must(os.WriteFile(m.log()+".cpu", []byte(get(fmt.Sprintf("http://%s/debug/pprof/profile?seconds=%.0f", m.http(), profile.Seconds()))), 0o600))
							}()
						}
					}
					time.Sleep(25 * time.Second)
					old.power()
				} else {
					get("http://" + old.http() + "/lab/move")
				}
				time.Sleep(20 * time.Second)
				gap := l.pause().Round(time.Millisecond)
				if i%2 == 0 {
					took = append(took, gap)
				} else {
					moves = append(moves, gap)
				}
			}
			fmt.Printf("  longest time without a confirmed submission: killed %v, moved %v\n", took, moves)
		}
		jobs, results := l.check()
		close(l.stop)
		l.wg.Wait()
		c.stop()
		fmt.Printf("  confirmed jobs %d, results %d, wrong %d\n", jobs, results, len(l.wrong))
	}
	return nil
}

// cuts breaks the group again and again and checks every confirmation.
func cuts(fs *flag.FlagSet, args []string) error {
	root, db, rounds := fs.String("root", "", ""), fs.String("db", "", "generated queue.db"), fs.Int("n", 60, "")
	only := fs.String("only", "", "comma list of faults")
	alone := fs.Bool("alone", false, "one member, whose log has no copies")
	fs.Parse(args)
	isolate()
	size := 3
	if *alone {
		size = 1
	}
	delay := cmp.Or(os.Getenv("LAB_DELAY"), "0.2ms")
	c := newCluster(*root, size, delay)
	c.lossy, c.trailing = true, cmp.Or(os.Getenv("LAB_TRAILING"), "300")
	must(sh("mkdir -p %[1]s/d0/queue && cp %[2]s %[1]s/d0/queue/queue.db", *root, *db))
	c.start()
	l := newLoad(c.addresses())
	l.workers, l.every, l.submits, l.timeout = 8, 100*time.Millisecond, 50*time.Millisecond, 500*time.Millisecond
	if far, err := time.ParseDuration(delay); err == nil {
		l.timeout += 20 * far // a submission takes some ways there and back
	}
	l.run()
	for _, at := range l.nodes {
		probers, _ := strconv.Atoi(cmp.Or(os.Getenv("LAB_PROBERS"), "2"))
		for range probers {
			l.wg.Go(func() { l.probe(at) })
		}
	}
	pause := func(lo, hi int) { time.Sleep(time.Duration(lo+rand.IntN(hi-lo)) * time.Millisecond) }
	type fault struct {
		name string
		do   func(lead, a, b *machine)
	}
	faults := []fault{
		{"cut-leader", func(lead, _, _ *machine) { lead.cut(); pause(3000, 8000); lead.power() }},
		{"cut-leader-brief", func(lead, _, _ *machine) { lead.cut(); pause(1, 600); lead.power() }},
		{"cut-standby", func(_, a, _ *machine) { a.cut(); pause(500, 6000); a.power() }},
		{"cut-standby-long", func(_, a, _ *machine) { a.cut(); time.Sleep(35 * time.Second); a.power(); pause(3000, 5000) }}, // needs a whole copy
		{"cut-leader-and-standby", func(lead, a, _ *machine) {
			lead.cut()
			a.cut()
			pause(1000, 5000)
			a.power()
			pause(1, 2000)
			lead.power()
		}},
		{"cut-all", func(lead, a, b *machine) {
			lead.cut()
			b.cut()
			a.cut()
			pause(100, 2000)
			a.power()
			b.power()
			lead.power()
		}},
		{"restart-all", func(lead, a, b *machine) { // so that several want the lead at once
			for range 10 {
				for _, m := range []*machine{lead, a, b} {
					m.mu.Lock()
					m.node.Process.Kill()
					m.mu.Unlock()
				}
				pause(3000, 6000)
			}
		}},
		{"split-leader-still-seen", func(lead, a, b *machine) {
			for _, o := range []*machine{a, b} {
				c.block(lead, o)
				c.block(o, lead)
			}
			pause(4000, 9000)
			c.heal()
		}},
		{"split-one-way", func(lead, a, b *machine) { c.block(lead, a); c.block(lead, b); pause(4000, 8000); c.heal() }},
		{"unplug-leader", func(lead, _, _ *machine) { must(sh("ip link set v%d down", lead.i)); pause(4000, 8000); c.heal() }},
		{"split-all", func(lead, a, b *machine) {
			for _, p := range [][2]*machine{{lead, a}, {lead, b}, {a, b}} {
				c.block(p[0], p[1])
				c.block(p[1], p[0])
			}
			pause(3000, 6000)
			c.heal()
		}},
		{"freeze-leader", func(lead, _, _ *machine) {
			lead.node.Process.Signal(syscall.SIGSTOP)
			pause(3000, 7000)
			lead.node.Process.Signal(syscall.SIGCONT)
		}},
		{"stall-leader-disk", func(lead, _, _ *machine) { lead.disk.Process.Signal(syscall.SIGHUP); pause(15500, 17000) }},
		{"full-leader-disk", func(lead, _, _ *machine) {
			lead.disk.Process.Signal(syscall.SIGUSR1)
			pause(6000, 9000)
			lead.disk.Process.Signal(syscall.SIGUSR2)
		}},
		{"cut-leader-when-full", func(lead, _, _ *machine) {
			lead.disk.Process.Signal(syscall.SIGUSR1)
			pause(1, 4000)
			lead.cut()
			pause(500, 3000)
			lead.power()
		}},
		{"hang-while-copying", func(lead, _, _ *machine) { // the next leader's disk
			lead.mu.Lock()
			lead.node.Process.Kill()
			lead.mu.Unlock()
			for start := time.Now(); time.Since(start) < 10*time.Second; time.Sleep(2 * time.Millisecond) {
				for _, m := range c.m {
					if m.state().State != "Leader" {
						continue
					}
					made, _ := filepath.Glob(filepath.Join(m.behind(), "queue", store.StandbyDir, "run-*", "queue.db"))
					opened, _ := filepath.Glob(filepath.Join(m.behind(), "queue", store.StandbyDir, "run-*", "queue.db-wal"))
					if len(made) == 1 && len(opened) == 0 {
						log.Printf("n%d leads, and its disk hangs while it copies", m.i)
						m.disk.Process.Signal(syscall.SIGSTOP)
						time.Sleep(50 * time.Second)
						m.disk.Process.Signal(syscall.SIGCONT)
						return
					}
				}
			}
		}},
		{"boot-before-network", func(lead, _, _ *machine) {
			lead.cut()
			must(sh("ip link set v%d down", lead.i))
			pause(4000, 6000)
			lead.power()
			pause(8000, 15000)
			c.heal()
		}},
		{"rule-out-while-one-is-down", func(lead, a, b *machine) {
			b.cut()
			pause(9000, 12000) // its reports are missed
			l.never(a.name())
			pause(5000, 9000)
			b.power()
			pause(5000, 30000)
			l.never()
			if !c.whole() {
				c.tell()
				l.say("%s never holds a copy again", a.name())
			}
		}},
		{"cut-with-two-left", func(lead, a, b *machine) { // away from home, with no NAS to keep the key
			if a.i == 0 {
				a = b
			}
			l.never(a.name())
			pause(8000, 12000)
			lead.cut()
			pause(500, 3000)
			lead.power()
			c.serving()
			l.never()
			if !c.whole() {
				c.tell()
				l.say("%s never holds a copy again", a.name())
			}
		}},
		{"restart-with-two-left", func(lead, a, b *machine) {
			c.twoLeft(l, lead, a, b, func(away, _ *machine) {
				for range 3 {
					away.mu.Lock()
					away.node.Process.Kill()
					away.mu.Unlock()
					pause(3000, 6000)
				}
			})
		}},
		{"stall-home-with-two-left", func(lead, a, b *machine) {
			c.twoLeft(l, lead, a, b, func(_, home *machine) { home.disk.Process.Signal(syscall.SIGHUP); pause(15500, 17000) })
		}},
		{"restart-while-home-has-no-vote", func(lead, a, b *machine) { // and no NAS keeps the key
			c.twoLeft(l, lead, a, b, func(away, home *machine) {
				home.disk.Process.Signal(syscall.SIGHUP)
				for start := time.Now(); !slices.Equal(away.state().Votes, []string{away.name()}); time.Sleep(20 * time.Millisecond) {
					if time.Since(start) > 30*time.Second {
						c.tell()
						l.say("home keeps its vote, although its disk stalls")
						return
					}
				}
				away.mu.Lock()
				away.node.Process.Kill()
				away.mu.Unlock()
				pause(3000, 6000)
			})
		}},
		{"home-differs-with-two-left", func(lead, a, b *machine) {
			c.twoLeft(l, lead, a, b, func(_, home *machine) {
				home.cut()
				spoil(home.behind(), true)
				pause(1, 6000)
				home.power()
				pause(8000, 12000)
			})
		}},
		{"home-is-damaged-with-two-left", func(lead, a, b *machine) {
			c.twoLeft(l, lead, a, b, func(_, home *machine) {
				home.cut()
				spoil(home.behind(), false)
				pause(1, 6000)
				home.power()
				pause(8000, 12000)
			})
		}},
		{"home-from-old-image-with-two-left", func(lead, a, b *machine) {
			c.twoLeft(l, lead, a, b, func(_, home *machine) {
				home.cut()
				must(sh("rm -rf %[1]s.old && cp -a %[1]s %[1]s.old", home.behind()))
				home.power()
				pause(3000, 20000)
				home.cut()
				must(sh("rm -rf %[1]s && mv %[1]s.old %[1]s", home.behind()))
				pause(1, 6000)
				home.power()
				pause(8000, 12000)
			})
		}},
		{"one-way-pairs", func(lead, a, b *machine) {
			for _, p := range [][2]*machine{{lead, a}, {a, lead}, {a, b}, {b, a}} {
				c.block(p[0], p[1])
				pause(4000, 6000)
				c.heal()
				pause(1000, 2000)
			}
		}},
		{"move", func(lead, _, _ *machine) { get("http://" + lead.http() + "/lab/move") }},
		{"cut-while-moving", func(lead, _, _ *machine) {
			go get("http://" + lead.http() + "/lab/move")
			pause(1, 60)
			lead.cut()
			pause(500, 3000)
			lead.power()
		}},
	}
	if *only != "" {
		if !*alone {
			faults = append(faults,
				fault{"slow-takeover", func(lead, a, b *machine) { c.slowTakeover(l, lead, a, b, false) }},
				fault{"busy-takeover", func(lead, a, b *machine) { c.slowTakeover(l, lead, a, b, true) }})
		}
		faults = slices.DeleteFunc(faults, func(f fault) bool { return !slices.Contains(strings.Split(*only, ","), f.name) })
	}
	if *alone {
		faults = slices.DeleteFunc(faults, func(f fault) bool {
			return !strings.Contains(f.name, "-leader") || strings.HasPrefix(f.name, "split") || strings.Contains(f.name, "standby")
		})
	}
	gaps := map[string][]time.Duration{}
	pause(3000, 3001)
	for i := range *rounds {
		f := faults[i%len(faults)]
		lead := c.leader()
		others := slices.DeleteFunc(slices.Clone(c.m), func(m *machine) bool { return m == lead })
		others = append(others, nil, nil)[:2]
		rand.Shuffle(2, func(i, j int) { others[i], others[j] = others[j], others[i] })
		l.reset()
		f.do(lead, others[0], others[1])
		// Confirmed work must flow again before the next fault.
		if !l.awaitSubmissions(2 * time.Minute) {
			c.tell()
			log.Fatalf("WRONG round %d %s: nothing confirmed for two minutes", i+1, f.name)
		}
		pause(300, 3000)
		jobs, results := l.check()
		if won, err := led(c.logs()); err != nil {
			l.say("%v", err)
		} else {
			log.Printf("%d terms were won, each by one member", won)
		}
		l.mu.Lock()
		gap, wrong, term := l.gap, len(l.wrong), l.topTerm
		l.mu.Unlock()
		gaps[f.name] = append(gaps[f.name], gap.Round(10*time.Millisecond))
		log.Printf("round %d %s: pause %s, term %d, checked %d jobs and %d results, wrong %d", i+1, f.name, gap.Round(time.Millisecond), term, jobs, results, wrong)
	}
	// Drain, then compare the standbys' files byte for byte.
	l.mu.Lock()
	l.paused = true
	l.mu.Unlock()
	time.Sleep(8 * time.Second)
	jobs, results := l.check()
	l.repeat()
	close(l.stop)
	l.wg.Wait()
	l.stop = make(chan struct{})
	var same string
	if *alone {
		c.stop()
		same = "the plain queue holds it all"
		if err := l.fold(c.m[0].behind()); err != nil {
			l.say("without the log: %v", err)
			same = "the plain queue is WRONG"
		}
	} else {
		same = compare(c, l)
		c.stop()
	}
	for _, f := range faults {
		slices.Sort(gaps[f.name])
		fmt.Printf("%-24s n=%d pauses %v\n", f.name, len(gaps[f.name]), gaps[f.name])
	}
	fmt.Printf("%d rounds, %d confirmed submissions, %d confirmed results, %d direct probes, %d results confirmed late, %s, wrong %d\n", *rounds, jobs, results, l.probes, l.late, same, len(l.wrong))
	for _, w := range l.wrong {
		fmt.Println("WRONG", w)
	}
	if len(l.wrong) != 0 {
		os.Exit(1)
	}
	return nil
}

func compare(c *cluster, l *load) string {
	for range 20 {
		lead := c.leader()
		others := slices.DeleteFunc(slices.Clone(c.m), func(m *machine) bool { return m == lead })
		lead.node.Process.Signal(syscall.SIGSTOP)
		time.Sleep(300 * time.Millisecond)
		a, b := others[0].state(), others[1].state()
		if a.Applied == 0 || a.Applied != b.Applied || a.Last != a.Applied || b.Last != b.Applied {
			lead.node.Process.Signal(syscall.SIGCONT)
			time.Sleep(3 * time.Second)
			continue
		}
		for _, m := range others { // the process only: this is no power cut
			m.mu.Lock()
			m.on = false
			m.node.Process.Kill()
			m.mu.Unlock()
		}
		time.Sleep(200 * time.Millisecond)
		if err := sh("cmp %s %s", copied(others[0].behind()), copied(others[1].behind())); err != nil {
			l.say("standby files differ at entry %d: %v", a.Applied, err)
			return "standby files DIFFER"
		}
		if err := sound(others[0].behind(), filepath.Join(c.m[0].behind(), "queue", contract.QueueKey)); err != nil {
			l.say("standby file is damaged: %v", err)
			return "standby file DAMAGED"
		}
		return "standby files identical and sound"
	}
	return "standby files not compared"
}

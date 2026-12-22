package scenario

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

func (f *fleet) hostOff(h contract.HostOff) contract.HostState {
	f.t.Helper()
	var st contract.HostState
	if err := f.c.Call(f.ctx, http.MethodPost, "/api/hosts/"+h.Machine+"/maintenance", h, &st); err != nil {
		f.t.Fatalf("maintenance: %v", err)
	}
	return st
}

// Leaving (spec §2.6): leave stops new work at once and moves running
// work; --now stops everything.
func TestLeave(t *testing.T) {
	t.Parallel()
	t.Run("a machine that left takes no more work", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		if _, err := f.c.Leave(f.ctx, "cpu-a", false); err != nil {
			t.Fatal(err)
		}
		j := f.submit(command("after-leave"))
		for range 5 {
			f.step()
		}
		if f.machine("cpu-a").runs(j.ID) {
			t.Fatal("a leaving machine started work")
		}
	})
	t.Run("leave --now moves running work to a peer", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		a, b := f.machine("cpu-a"), f.machine("cpu-b")
		j := f.submit(resumable(command("mover")))
		f.until("running", func() bool { return a.runs(j.ID) || b.runs(j.ID) })
		from, to := a, b
		if b.runs(j.ID) {
			from, to = b, a
		}
		if _, err := f.c.Leave(f.ctx, from.id, true); err != nil {
			t.Fatal(err)
		}
		f.until("the stop reaches the leaving machine", func() bool { return from.stopped(j.ID) != nil })
		if err := from.exit(j.ID, 143, nil); err != nil {
			t.Fatal(err)
		}
		f.until("the peer runs it", to.runsAny(j.ID))
		if got := f.job(j.ID); got.InfrastructureRetries != 0 || got.Losses != 0 {
			t.Fatalf("a planned move charged a retry: %+v", got)
		}
	})
}

// A machine that is gone (silent, holding nothing) is forgotten when an
// operator makes it leave; a machine still checking in only leaves. Records
// carried over from r6.77's per-GPU workers were such machines.
func TestLeaveForgetsAGoneMachine(t *testing.T) {
	t.Parallel()
	f := newFleet(t, cpuBox, cpuBox)
	f.machine("cpu-b").online = false
	f.wait(10 * time.Minute)
	names := func() []string {
		v, err := f.node.Queue.View(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, m := range v.Machines {
			out = append(out, m.ID)
		}
		slices.Sort(out)
		return out
	}
	if _, err := f.c.Leave(f.ctx, "cpu-b", true); err != nil {
		t.Fatal(err)
	}
	if _, err := f.c.Leave(f.ctx, "cpu-a", false); err != nil {
		t.Fatal(err)
	}
	if got := names(); !slices.Equal(got, []string{"cpu-a"}) {
		t.Fatalf("machines after leave: %v, want the live one kept and the gone one forgotten", got)
	}
	f.restart()
	if got := names(); !slices.Equal(got, []string{"cpu-a"}) {
		t.Fatalf("machines after a queue restart: %v", got)
	}
	f.machine("cpu-b").online = true
	f.until("the returning worker joins again", func() bool { return slices.Contains(names(), "cpu-b") })
}

// Production (spec §2.4 rank, §2.5 moves, MY-56): first in rank, uses idle
// capacity before interrupting anything, and preempts only through exact
// release.
func TestProduction(t *testing.T) {
	t.Parallel()
	t.Run("a host switched off keeps production queued until it is back on", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		f.hostOff(contract.HostOff{Machine: "cpu-a", Off: true, Reason: "service"})
		j := f.submit(class(command("prod"), "production"))
		f.step()
		f.step()
		if r := f.reason(j.ID); r != contract.ReasonMachineOff {
			t.Fatalf("reason %q", r)
		}
		f.hostOff(contract.HostOff{Machine: "cpu-a", Off: false})
		f.until("it starts", f.machine("cpu-a").runsAny(j.ID))
	})
	t.Run("production takes the next opening before a lower class", func(t *testing.T) {
		f := newFleet(t)
		low := f.submit(sized(command("low"), 60))
		prod := f.submit(sized(class(command("prod"), "production"), 60))
		m := f.join(cpuBox, "late")
		f.until("one starts", func() bool { return len(m.running()) > 0 })
		if !m.runs(prod.ID) || m.runs(low.ID) {
			t.Fatalf("running %v", m.running())
		}
	})
	t.Run("arriving production uses an idle machine before preempting", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		a, b := f.machine("cpu-a"), f.machine("cpu-b")
		low := f.submit(sized(resumable(command("low")), 60))
		f.until("low runs", func() bool { return a.runs(low.ID) || b.runs(low.ID) })
		prod := f.submit(sized(class(command("prod"), "production"), 60))
		f.until("production runs", func() bool { return a.runs(prod.ID) || b.runs(prod.ID) })
		if a.stopped(low.ID) != nil || b.stopped(low.ID) != nil {
			t.Fatal("production preempted while a machine was idle")
		}
	})
	t.Run("preemption waits for exact release", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		low := f.submit(sized(resumable(command("low")), 60))
		f.until("low runs", m.runsAny(low.ID))
		prod := f.submit(sized(class(command("prod"), "production"), 60))
		f.until("low is asked to stop", func() bool { return m.stopped(low.ID) != nil })
		if d := m.stopped(low.ID); d.Cause != contract.StopPreempt || !d.Save {
			t.Fatalf("stop %+v", d)
		}
		f.step()
		f.step()
		if m.runs(prod.ID) {
			t.Fatal("production started before the release")
		}
		m.exit(low.ID, 143, nil)
		f.until("production starts after the release", m.runsAny(prod.ID))
		if got := f.job(low.ID); got.State != contract.StateQueued || got.InfrastructureRetries != 0 {
			t.Fatalf("preempted job %s retries %d", got.State, got.InfrastructureRetries)
		}
	})
	t.Run("a repeat production job on an XPU host takes one card and stops nothing else", func(t *testing.T) {
		// The canary's shape: the command's history was recorded from an
		// entry that names no OS or arch; the production entry names them.
		f := newFleet(t, xpuHost)
		m := f.machine("xpu-a")
		xpu := func(s contract.Spec) contract.Spec {
			s.Needs = contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"xpu"}}, MemoryGB: 4}
			return s
		}
		first := f.submit(xpu(command("serve")))
		f.until("the history run starts", m.runsAny(first.ID))
		m.attempt(first.ID).foot = 2 * gib
		if err := m.exit(first.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		holderSpec := func(name string) contract.Spec {
			s := sized(xpu(resumable(command(name))), 8)
			s.Needs.MemoryGB = 22
			return s
		}
		holders := []string{f.submit(holderSpec("exp-a")).ID, f.submit(holderSpec("exp-b")).ID}
		f.until("both cards are held", func() bool { return m.runs(holders[0]) && m.runs(holders[1]) })
		prod := xpu(class(keyed(command("serve"), "prod"), "production"))
		prod.Targets = []contract.ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "xpu"}}
		j := f.submit(prod)
		f.until("a holder is asked to stop", func() bool { return m.stopped(holders[0]) != nil || m.stopped(holders[1]) != nil })
		for range 3 {
			f.step()
		}
		if m.stopped(holders[0]) != nil && m.stopped(holders[1]) != nil {
			t.Fatal("production stopped both card holders for one card")
		}
		stopped, kept := holders[0], holders[1]
		if m.stopped(kept) != nil {
			stopped, kept = kept, stopped
		}
		m.exit(stopped, 143, nil)
		f.until("production starts", m.runsAny(j.ID))
		a := m.attempt(j.ID)
		if len(a.launch.Devices) != 1 || a.launch.Expected["ram"] != 2*gib {
			t.Fatalf("production took cards %v and %d GiB of RAM, want one card and its measured 2 GiB", a.launch.Devices, a.launch.Expected["ram"]/gib)
		}
		if m.stopped(kept) != nil || !m.runs(kept) {
			t.Fatalf("%s stopped beside the one card production needed", kept)
		}
	})
	t.Run("production is never stopped for lower work", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		prod := f.submit(sized(class(resumable(command("prod")), "production"), 60))
		f.until("production runs", m.runsAny(prod.ID))
		f.submit(sized(class(command("deadline"), "deadline"), 60))
		for range 5 {
			f.step()
		}
		if m.stopped(prod.ID) != nil {
			t.Fatal("production stopped for a lower tier")
		}
	})
}

// Save and move (spec §2.5, §3.5): a saving job resumes from its newest
// accepted save elsewhere, keeps its ID and spends no retry.
func TestSaveAndMove(t *testing.T) {
	t.Parallel()
	t.Run("a stopped job resumes its newest accepted save on another machine", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		a, b := f.machine("cpu-a"), f.machine("cpu-b")
		j := f.submit(resumable(command("train")))
		f.until("running", func() bool { return a.runs(j.ID) || b.runs(j.ID) })
		from, to := a, b
		if b.runs(j.ID) {
			from, to = b, a
		}
		if ack, err := from.save(j.ID, 3, "state-3"); err != nil || !ack.Accepted {
			t.Fatalf("save %+v %v", ack, err)
		}
		if ack, _ := from.save(j.ID, 2, "older"); ack.Accepted || ack.Generation != 3 {
			t.Fatalf("an older generation was accepted: %+v", ack)
		}
		f.hostOff(contract.HostOff{Machine: from.id, Off: true, Stop: true, Reason: "service"})
		f.until("stop", func() bool { return from.stopped(j.ID) != nil })
		from.exit(j.ID, 143, nil)
		f.until("resumes on the peer", to.runsAny(j.ID))
		l := to.attempt(j.ID).launch
		if l.Resume == nil || l.Resume.Generation != 3 || l.Ref.Job != j.ID {
			t.Fatalf("launch resume %+v", l.Resume)
		}
		if got := f.job(j.ID); got.InfrastructureRetries != 0 || got.Losses != 0 {
			t.Fatalf("charged %+v", got)
		}
	})
	t.Run("a failing NAS mirror is reported and the queue keeps serving", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		f.nas = filepath.Join(f.root, "nas")
		if err := os.WriteFile(f.nas, nil, 0o600); err != nil { // no folder can be made under it
			t.Fatal(err)
		}
		f.restart()
		var logs syncBuffer
		log.SetOutput(&logs)
		defer log.SetOutput(os.Stderr)
		ctx, cancel := context.WithCancel(f.ctx)
		ran := make(chan error, 1)
		go func() { ran <- f.node.Run(ctx) }()
		defer cancel()
		m := f.machine("cpu-a")
		j := f.submit(resumable(command("mirrored")))
		f.until("running", m.runsAny(j.ID))
		if ack, err := m.save(j.ID, 1, "s1"); err != nil || !ack.Accepted {
			t.Fatalf("save %+v %v", ack, err)
		}
		waitFor(t, "the mirror failure", func() bool { return strings.Contains(logs.String(), "checkpoint mirror") || len(ran) > 0 })
		if len(ran) > 0 {
			t.Fatalf("the queue stopped: %v", <-ran)
		}
		m.exit(j.ID, 0, nil)
		f.until("it succeeds", f.is(j.ID, contract.StateSucceeded))
		cancel()
		if err := <-ran; err != nil {
			t.Fatalf("run: %v", err)
		}
	})
	t.Run("a hung NAS delays neither retention nor check-ins, shows in status, and the mirror finishes once it answers", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		f.nas, f.keep = filepath.Join(f.root, "nas"), 30*time.Minute
		f.restart()
		ctx, cancel := context.WithCancel(f.ctx)
		ran := make(chan error, 1)
		go func() { ran <- f.node.Run(ctx) }()
		defer func() {
			cancel()
			if err := <-ran; err != nil {
				t.Errorf("run: %v", err)
			}
		}()
		orphan := f.put("an upload no job names")
		m := f.machine("cpu-a")
		j := f.submit(resumable(command("mirrored")))
		f.until("running", m.runsAny(j.ID))
		// The job's mirror folder holds a FIFO where checkpoint.json goes:
		// the mirror's first NAS operation for it blocks in the kernel, as
		// on a hung mount, until something opens the other end.
		dir := filepath.Join(f.nas, "mycelium-checkpoint-mirror", j.ID)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		fifo := filepath.Join(dir, "checkpoint.json")
		makeTestFIFO(t, fifo)
		if ack, err := m.save(j.ID, 1, "s1"); err != nil || !ack.Accepted {
			t.Fatalf("save %+v %v", ack, err)
		}
		var nas *os.File
		waitFor(t, "the mirror to block on the NAS", func() bool {
			var err error
			nas, err = os.OpenFile(fifo, os.O_WRONLY|syscall.O_NONBLOCK, 0) // succeeds only once the mirror waits on it
			return err == nil
		})
		defer nas.Close()

		// An hour on, the hourly retention sweep runs and the queue answers
		// check-ins (step fails the test on a check-in error) while the
		// mirror stays blocked.
		f.clock.Advance(time.Hour)
		waitFor(t, "the sweep to free the orphan", func() bool { _, err := f.fetch(orphan); return code(err) == contract.CodeResultExpired })
		f.step()
		f.step()
		alerts := func() []string {
			raw, err := f.c.Status(f.ctx, "")
			var st contract.CompactStatus
			if err == nil {
				err = json.Unmarshal(raw, &st)
			}
			if err != nil {
				t.Fatal(err)
			}
			var codes []string
			for _, a := range st.Alerts {
				codes = append(codes, a.Code)
			}
			return codes
		}
		if got := alerts(); !slices.Contains(got, "checkpoint_mirror_stuck") {
			t.Fatalf("status alerts %v", got)
		}

		// The NAS answers: the same pass finishes and the alert clears.
		nas.Close()
		waitFor(t, "the mirror to finish", func() bool {
			if info, err := os.Lstat(fifo); err != nil || !info.Mode().IsRegular() {
				return false // still the FIFO: reading it would block the test
			}
			data, err := os.ReadFile(fifo)
			var cp contract.FileCheckpoint
			return err == nil && json.Unmarshal(data, &cp) == nil && cp.Generation == 1
		})
		if got := alerts(); len(got) != 0 {
			t.Fatalf("status alerts %v after the mirror finished", got)
		}
	})
	t.Run("a mirrored checkpoint goes once its finished job's files expire, and an unknown job's stays", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		f.nas = filepath.Join(f.root, "nas")
		f.restart()
		ctx, cancel := context.WithCancel(f.ctx)
		ran := make(chan error, 1)
		go func() { ran <- f.node.Run(ctx) }()
		defer func() {
			cancel()
			if err := <-ran; err != nil {
				t.Errorf("run: %v", err)
			}
		}()
		mirrored := func(id string) bool {
			_, err := os.Stat(filepath.Join(f.nas, "mycelium-checkpoint-mirror", id, "checkpoint.json"))
			return err == nil
		}
		m := f.machine("cpu-a")
		save := func(name string) string {
			j := f.submit(resumable(command(name)))
			f.until("running", m.runsAny(j.ID))
			if ack, err := m.save(j.ID, 1, "s1"); err != nil || !ack.Accepted {
				t.Fatalf("save %+v %v", ack, err)
			}
			waitFor(t, "the mirror of "+name, func() bool { return mirrored(j.ID) })
			return j.ID
		}
		done := save("done")
		unknown := filepath.Join(f.nas, "mycelium-checkpoint-mirror", "00000000deadbeef")
		if err := os.MkdirAll(unknown, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(unknown, "checkpoint.json"), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
		m.exit(done, 0, nil)
		f.until("it succeeds", f.is(done, contract.StateSucceeded))
		f.clock.Advance(73 * time.Hour)
		f.step()
		live := save("live") // a job change starts the next pass
		waitFor(t, "the expired mirror to go", func() bool { return !mirrored(done) })
		if !mirrored(live) || !mirrored(filepath.Base(unknown)) {
			t.Fatal("a live or unknown job's mirror was removed")
		}
	})
	t.Run("a sleep notice resumes the job elsewhere at once without a charge", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		a, b := f.machine("cpu-a"), f.machine("cpu-b")
		j := f.submit(resumable(command("sleepy")))
		f.until("running", func() bool { return a.runs(j.ID) || b.runs(j.ID) })
		from, to := a, b
		if b.runs(j.ID) {
			from, to = b, a
		}
		from.save(j.ID, 1, "s1")
		if err := f.c.Sleep(f.ctx, contract.SleepNotice{Machine: from.id, Session: from.session}); err != nil {
			t.Fatal(err)
		}
		from.online = false // asleep
		f.until("resumes on the peer", to.runsAny(j.ID))
		if got := f.job(j.ID); got.InfrastructureRetries != 0 || got.Losses != 0 {
			t.Fatalf("charged %+v", got)
		}
	})
	t.Run("a late result from the former machine cannot replace the accepted one", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		a, b := f.machine("cpu-a"), f.machine("cpu-b")
		j := f.submit(resumable(command("late")))
		f.until("running", func() bool { return a.runs(j.ID) || b.runs(j.ID) })
		from, to := a, b
		if b.runs(j.ID) {
			from, to = b, a
		}
		old := from.attempt(j.ID)
		f.hostOff(contract.HostOff{Machine: from.id, Off: true, Stop: true, Reason: "service"})
		f.until("stop", func() bool { return from.stopped(j.ID) != nil })
		from.exit(j.ID, 143, nil)
		f.until("resumes on the peer", to.runsAny(j.ID))
		to.exit(j.ID, 0, map[string]string{"r": "accepted"})
		zero := 0
		err := f.c.Complete(f.ctx, contract.AttemptResult{Ref: old.ref, Machine: from.id, Session: from.session, Success: true, ExitCode: &zero,
			Outcome: contract.OutcomeAccepted, Released: true})
		if code(err) != contract.CodeRequestStale {
			t.Fatalf("late result: %v", err)
		}
	})
	t.Run("a silent machine keeps custody until it confirms the lost tree", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox, cpuBox)
		j := f.submit(resumable(command("lost")))
		var from *machine
		f.until("running", func() bool {
			for _, m := range f.m {
				if m.runs(j.ID) {
					from = m
				}
			}
			return from != nil
		})
		from.checkin() // the queue hears the command started: a confirmed loss counts
		from.save(j.ID, 2, "s2")
		from.online = false
		for range 30 {
			f.step()
		}
		if got := f.job(j.ID); got.State != contract.StateRunning || got.Attempt != 1 || got.Losses != 0 {
			t.Fatalf("silence changed custody: %s attempt=%d losses=%d", got.State, got.Attempt, got.Losses)
		}
		old := from.attempt(j.ID)
		from.mu.Lock()
		delete(from.attempts, old.ref)
		from.mu.Unlock()
		f.hostOff(contract.HostOff{Machine: from.id, Off: true})
		from.checkin() // the returning worker confirms that no tree remains
		f.until("it runs elsewhere", func() bool {
			for _, m := range f.m {
				if m != from && m.runs(j.ID) {
					return true
				}
			}
			return false
		})
		got := f.job(j.ID)
		if got.Losses != 1 {
			t.Fatalf("losses %d", got.Losses)
		}
	})
}

// Pipelines (spec §2.2): a consumer gets its producer's accepted bytes; a
// fan-out returns one keyed result per piece.
func TestPipeline(t *testing.T) {
	t.Parallel()
	t.Run("a consumer gets the producer's accepted output on another machine", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		p := command("produce")
		p.Outputs = map[string]string{"out.txt": "out.txt"}
		prod := f.submit(p)
		c := command("consume")
		c.After = &contract.PieceDependency{Job: prod.ID, Outputs: map[string]string{"in.txt": "out.txt"}}
		cons := f.submit(c)
		f.step()
		if r := f.reason(cons.ID); r != contract.ReasonUpstream {
			t.Fatalf("consumer reason %q", r)
		}
		var pm *machine
		f.until("producer runs", func() bool {
			for _, m := range f.m {
				if m.runs(prod.ID) {
					pm = m
				}
			}
			return pm != nil
		})
		pm.exit(prod.ID, 0, map[string]string{"out.txt": "bytes from the producer"})
		var cm *machine
		f.until("consumer runs", func() bool {
			for _, m := range f.m {
				if m.runs(cons.ID) {
					cm = m
				}
			}
			return cm != nil
		})
		in := cm.attempt(cons.ID).launch.Inputs["in.txt"]
		if got, err := f.fetch(in); err != nil || got != "bytes from the producer" {
			t.Fatalf("consumer input %q %v", got, err)
		}
	})
	t.Run("a failed producer fails its consumer", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		p := command("produce")
		p.Outputs = map[string]string{"o": "o"}
		prod := f.submit(p)
		c := command("consume")
		c.After = &contract.PieceDependency{Job: prod.ID, Outputs: map[string]string{"i": "o"}}
		cons := f.submit(c)
		f.until("producer runs", m.runsAny(prod.ID))
		m.exit(prod.ID, 1, nil)
		f.until("consumer fails", f.is(cons.ID, contract.StateFailed))
	})
	t.Run("pieces run on different machines and return one result per key", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		s := command("pieces")
		s.Outputs = map[string]string{"r": "r"}
		s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{"1"}}, {Key: "b", Args: []string{"2"}}}}
		parent := f.submit(keyed(s, "fan-1"))
		children := f.job(parent.ID).FanOut.Children
		f.until("both pieces run", func() bool {
			n := 0
			for _, id := range children {
				for _, m := range f.m {
					if m.runs(id) {
						n++
					}
				}
			}
			return n == 2
		})
		for i, id := range children {
			for _, m := range f.m {
				if m.runs(id) {
					m.exit(id, 0, map[string]string{"r": "piece " + itoa(int64(i))})
				}
			}
		}
		f.until("the parent succeeds", f.is(parent.ID, contract.StateSucceeded))
		if got := f.job(parent.ID); len(got.OutputRefs) != 2 || got.OutputRefs["a/r"].SizeBytes == 0 {
			t.Fatalf("parent outputs %v", got.OutputRefs)
		}
	})
	t.Run("fan-out max_concurrency holds in one pass", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		s := sized(command("limited"), 1)
		s.FanOut = &contract.FanOut{MaxConcurrency: 2, Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}, {Key: "c"}, {Key: "d"}}}
		f.submit(s)
		for range 4 {
			f.step()
			if n := len(m.running()); n > 2 {
				t.Fatalf("%d pieces run at once", n)
			}
		}
		if len(m.running()) != 2 {
			t.Fatalf("running %v", m.running())
		}
	})
}

// Restart safety (spec §2.6): the queue's database is on disk before it
// confirms anything; after a restart nothing requeues before the workers
// report, and keys still answer.
func TestRestart(t *testing.T) {
	t.Parallel()
	f := newFleet(t, cpuBox)
	m := f.machine("cpu-a")
	j := f.submit(keyed(command("survivor"), "keep-1"))
	f.until("running", m.runsAny(j.ID))
	f.restart()
	f.clock.Advance(10 * time.Second) // inside the restart grace
	f.tick()
	if f.state(j.ID) != contract.StateRunning {
		t.Fatalf("requeued before the worker reported: %s", f.state(j.ID))
	}
	m.checkin()
	for range 30 {
		f.step()
	}
	if got := f.job(j.ID); got.State != contract.StateRunning || got.Attempt != 1 {
		t.Fatalf("after the report: %s attempt %d", got.State, got.Attempt)
	}
	if again := f.submit(keyed(command("survivor"), "keep-1")); again.ID != j.ID {
		t.Fatalf("keyed repeat after restart %s", again.ID)
	}
	if err := m.exit(j.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
}

// Custody (spec §1 rule 4, §4.4): reports for anything but the current
// attempt are stale; a restarted worker adopts its attempts with
// previous_session; one machine runs one worker.
func TestCustody(t *testing.T) {
	t.Parallel()
	t.Run("a stale report is refused and listed for cleanup", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		j := f.submit(command("x"))
		f.until("running", m.runsAny(j.ID))
		bogus := contract.AttemptRef{Job: j.ID, Attempt: 9}
		m.mu.Lock()
		m.attempts[bogus] = &held{ref: bogus, phase: contract.PhaseRunning}
		m.mu.Unlock()
		reply := m.checkin()
		found := false
		for _, s := range reply.Stale {
			found = found || s == bogus
		}
		if !found {
			t.Fatalf("stale %v", reply.Stale)
		}
		if _, err := m.save(j.ID, 1, "s"); err != nil {
			t.Fatalf("the current attempt's save: %v", err)
		}
	})
	t.Run("a newer restarted worker adopts its running attempt", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		j := f.submit(command("adopted"))
		f.until("running", m.runsAny(j.ID))
		m.restartWorker()
		a := m.attempt(j.ID)
		report := struct {
			contract.Checkin
			FutureCapability bool `json:"future_capability"`
		}{
			Checkin: contract.Checkin{
				Machine: m.id, Session: m.session, PreviousSession: m.prev, Version: "v7-next",
				Sample:   m.sample(),
				Attempts: []contract.AttemptReport{{Ref: a.ref, LiveTree: true, Phase: a.phase, Started: true, StartedAt: a.began}},
			},
			FutureCapability: true,
		}
		var reply contract.CheckinReply
		if err := m.c.Call(f.ctx, http.MethodPost, "/api/workers/checkin", report, &reply); err != nil {
			t.Fatalf("the newer worker's check-in: %v", err)
		}
		if len(reply.Stale) != 0 {
			t.Fatalf("the adopted attempt was fenced: %v", reply.Stale)
		}
		if got := f.job(j.ID); got.State != contract.StateRunning || got.Attempt != 1 || got.Session != m.session {
			t.Fatalf("after adoption %s attempt %d session %s", got.State, got.Attempt, got.Session)
		}
		if err := m.exit(j.ID, 0, nil); err != nil {
			t.Fatalf("the adopted attempt's result: %v", err)
		}
	})
	t.Run("a second worker on one machine is refused", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		twin := &machine{f: f, id: m.id, session: "twin", prev: "other-ledger", k: m.k, c: f.c, online: true, attempts: map[contract.AttemptRef]*held{}}
		if _, err := twin.tryCheckin(); code(err) != contract.CodeMachineSessionConflict {
			t.Fatalf("twin: %v", err)
		}
	})
}

// syncBuffer collects log lines written from the queue's goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestStorageRoles(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		layout  string
		workers int
	}{{"single", 1}, {"three", 3}, {"nas", 5}, {"part-time", 5}} {
		t.Run(tc.layout, func(t *testing.T) {
			f := newFleet(t)
			for i := range tc.workers {
				f.join(cpuBox, "machine-"+itoa(int64(i)))
			}
			trial, err := files.NewStorageTrial(t.TempDir(), tc.layout, f.order)
			if err != nil {
				t.Fatal(err)
			}
			f.storage = trial
			f.restart()
			t.Cleanup(func() { f.close(); trial.Close() })
			set := func(host string, online bool) {
				t.Helper()
				if err := trial.SetOnline(host, online); err != nil {
					t.Fatal(err)
				}
			}
			if tc.layout == "part-time" {
				for _, id := range f.order[3:] {
					f.hostOff(contract.HostOff{Machine: id, Off: true, Reason: "owner Off"})
					set(id, false)
				}
			}
			s := resumable(command("save"))
			s.Outputs = map[string]string{"out": "out"}
			j := f.submit(s)
			running := func() *machine {
				var worker *machine
				f.until("attempt", func() bool {
					for _, m := range f.m {
						if m.runs(j.ID) {
							worker = m
							return true
						}
					}
					return false
				})
				return worker
			}
			m := running()
			if ack, err := m.save(j.ID, 1, "checkpoint"); err != nil || !ack.Accepted {
				t.Fatalf("save %+v %v", ack, err)
			}
			if _, err := f.pause(j.ID, contract.PauseJobRequest{Yield: true, Project: "proj", IfAttempt: &m.attempt(j.ID).ref.Attempt, Reason: "restore"}); err != nil {
				t.Fatal(err)
			}
			f.until("saving stop", func() bool { return m.stopped(j.ID) != nil })
			if err := m.exit(j.ID, 143, nil); err != nil {
				t.Fatal(err)
			}
			f.until("paused", f.is(j.ID, contract.StatePaused))
			f.restart()
			if tc.layout == "nas" {
				set("nas", false)
			} else if tc.layout != "single" {
				f.hostOff(contract.HostOff{Machine: m.id, Off: true, Reason: "lost producer"})
				m.online = false
				set(m.id, false)
			}
			producer := m
			if _, err := f.resume(j.ID, f.job(j.ID).PauseRevision); err != nil {
				t.Fatal(err)
			}
			m = running()
			resume := m.attempt(j.ID).launch.Resume
			if resume == nil || resume.Generation != 1 {
				t.Fatalf("resume %+v", resume)
			}
			if got, err := f.fetch(resume.Files["generation-1/state"]); err != nil || got != "checkpoint" {
				t.Fatalf("resume bytes %q %v", got, err)
			}
			if err := m.exit(j.ID, 0, map[string]string{"out": "finished"}); err != nil {
				t.Fatal(err)
			}
			ref := f.job(j.ID).OutputRefs["out"]
			check := func() {
				t.Helper()
				if got, err := f.fetch(ref); err != nil || got != "finished" {
					t.Fatalf("fetch %q %v", got, err)
				}
			}
			check()
			if tc.layout == "nas" {
				set("nas", true)
			}
			if !producer.online {
				producer.online = true
				set(producer.id, true)
				f.hostOff(contract.HostOff{Machine: producer.id})
			}
			if tc.layout == "single" {
				set(f.order[0], false)
				if ok, err := f.node.Blobs.Stat(f.ctx, ref); ok || err == nil {
					t.Fatal("read after sole loss")
				}
				return
			}
			steady := f.order
			if tc.layout == "part-time" {
				steady = steady[:3]
			}
			for _, id := range steady {
				set(id, false)
				check()
				set(id, true)
			}
			if tc.layout == "part-time" {
				// Each voter must compute and store while both owners are Off.
				// Leave exactly two storage routes so the tested voter must
				// really hold the result, then read with only that voter up.
				for i, id := range steady {
					for _, other := range steady {
						f.hostOff(contract.HostOff{Machine: other, Off: other != id, Reason: "exercise each voter"})
					}
					absent, peer := steady[(i+1)%3], steady[(i+2)%3]
					set(absent, false)
					spec := command("on-voter")
					spec.Outputs = map[string]string{"out": "out"}
					job := f.submit(spec)
					worker := f.machine(id)
					f.until("voter runs", worker.runsAny(job.ID))
					if err := worker.exit(job.ID, 0, map[string]string{"out": id}); err != nil {
						t.Fatal(err)
					}
					set(peer, false)
					if got, err := f.fetch(f.job(job.ID).OutputRefs["out"]); err != nil || got != id {
						t.Fatalf("voter %s served %q: %v", id, got, err)
					}
					set(peer, true)
					set(absent, true)
				}
			}
		})
	}
}

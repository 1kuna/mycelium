package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

var errNativePortCollision = errors.New("native sidecar address already in use")

const nativeBindAttempts = 3 // Whole-group preparation attempts, including the first.

// The anchor preserves the existing attempt PGID/recovery contract. All members
// inherit its cgroup and join its process group before their exec gate opens.
// Members attach to child cgroups before their exec gates open.
type nativeMember struct {
	memberOutcome
	PayloadPID       int       `json:"payload_pid,omitempty"`
	PayloadBirth     string    `json:"payload_birth,omitempty"`
	PayloadStartedAt time.Time `json:"payload_started_at"`
	exitObservation  *nativeExitObservation
	execReleased     bool   // guarded by p.mu; true only after the payload gate opened
	Name             string `json:"name"`
	PID              int    `json:"pid,omitempty"`
	Birth            string `json:"birth,omitempty"`
	ExitCode         *int   `json:"exit_code,omitempty"`
	Phase            string `json:"phase"`
	Cgroup           string `json:"cgroup,omitempty"`
	memory           *memoryAttempt
	MemoryGB         float64 `json:"memory_gb,omitempty"`
	cmd              *exec.Cmd
	done             chan struct{}
	err              error

	signalTarget *os.File // Transient pidfd for a namespace member's joined child.
}
type nativeGroup struct {
	custodyStart           *nativeLaunchCustody // Supervisor birth saved before any member gate.
	namespace              *nativeNamespace
	isolationPorts         []string
	stageFailure           bool // guarded by p.mu
	p                      *process
	worker                 Worker
	dir, identity, session string
	members                []*nativeMember
	ctx                    context.Context
	cancel                 context.CancelFunc
	main                   *nativeMember // guarded by p.mu
	releases               []func()
	memory                 *memoryAttempt
	control                *memoryAttempt
	memberMemory           map[string]*memoryAttempt
	custody                workerState
	supervisor             *exec.Cmd
	// warmUnsettled records that the helper loop ended because the queue
	// could not accept an item, rather than at completion or a stop.
	warmUnsettled atomic.Bool
}

// Only this attempt's payload leaves are shared for metrics. The aggregate
// parent and the supervisor/control leaf never become payload read grants.
func (g *nativeGroup) metricWorker() Worker {
	w := g.worker
	w.nativeMetricCgroups = nil
	for _, memory := range g.memberMemory {
		if memory != nil {
			w.nativeMetricCgroups = append(w.nativeMetricCgroups, memory.path)
		}
	}
	slices.Sort(w.nativeMetricCgroups)
	return w
}

func (g *nativeGroup) started() bool {
	g.p.mu.Lock()
	defer g.p.mu.Unlock()
	return g.main != nil
}

func nativeSidecarCount(j *Job, m *Machine) int {
	if j.Spec.Execution != nil {
		return len(j.Spec.Execution.Sidecars)
	}
	if len(j.Spec.Run.Sidecars) > 0 {
		return len(j.Spec.Run.Sidecars)
	}
	if m != nil && j.Extension != nil {
		for _, e := range j.Extensions {
			if e.Digest == j.Extension.Digest {
				if v := e.variant(machineTarget(m)); v != nil {
					return len(v.Execution.Sidecars)
				}
			}
		}
	}
	return 0
}

func (g *nativeGroup) save() error {
	g.p.mu.Lock()
	defer g.p.mu.Unlock()
	return g.saveLocked()
}

type nativeOutcomeRecord struct {
	Identity string          `json:"identity"`
	Members  []*nativeMember `json:"members"`
	Outcome  memberOutcome   `json:"outcome"`
}

func (g *nativeGroup) saveLocked() error {
	if err := saveWorkerJSON(g.dir, "attempt-"+g.identity+".json", g.custody); err != nil {
		return err
	}
	return saveWorkerJSON(g.dir, "native-"+g.identity+".json", nativeOutcomeRecord{g.identity, g.members, g.p.outcome})
}

// Called under p.mu, also held across fork/persistence and opening the exec
// gate. Network approval releases it and rechecks cancellation on reacquiring.
// A stop cannot race another member into execution. CPU main keeps its checkpoint
// helpers; non-user accelerator stops terminate all members together.
func (g *nativeGroup) stopLocked(now time.Time, grace time.Duration, kill bool) {
	p := g.p
	// Cancellation has two phases. Once main is gone, repeated queue force
	// directives must not shorten the sidecars' separately persisted grace.
	if p.userCancel && !p.job.Spec.Needs.cpuOnly() && g.custody.SidecarStopAt != nil {
		return
	}
	firstDelivery := !p.stopped
	if !p.stopped && !p.killed && g.memberFailure() != nil {
		g.stageFailure = true
	}
	g.cancel()
	cancelChanged := g.custody.UserCancel != p.userCancel
	g.custody.UserCancel = p.userCancel
	deadline := now.Add(grace)
	if grace >= 0 && (p.stopAt == nil || deadline.Before(*p.stopAt) || cancelChanged) {
		p.stopAt = &deadline
		g.custody.StopAt = &deadline
		if err := saveWorkerJSON(g.dir, "attempt-"+g.identity+".json", g.custody); err != nil &&
			!(kill && p.outcome.RSSLimit.pool() != "") {
			// Failed stop persistence cannot authorize additional execution.
			if p.stopGroup {
				g.signalLocked(nil, syscall.SIGTERM)
				p.stopped = true
			} else {
				if !p.job.Spec.Needs.cpuOnly() {
					g.signalLocked(g.main, syscall.SIGTERM)
					p.stopped = true
				} else {
					g.signalLocked(nil, syscall.SIGKILL)
					p.killed = true
				}
			}
		}
	}
	if kill {
		if !p.killed {
			if p.userCancel && !p.job.Spec.Needs.cpuOnly() {
				if g.main != nil {
					g.signalLocked(g.main, syscall.SIGKILL)
				}
			} else {
				g.signalLocked(nil, syscall.SIGKILL)
			}
			p.killed = true
		}
		return
	}
	if firstDelivery {
		p.stopped = true
		if g.main != nil && !p.stopGroup {
			g.signalLocked(g.main, syscall.SIGTERM)
		} else {
			g.signalLocked(nil, syscall.SIGTERM)
		}
		if p.stopGroup {
			_ = g.memory.termOutsideGroups(map[int]bool{g.supervisor.Process.Pid: true})
		}
	}
}

func (g *nativeGroup) signalLocked(member *nativeMember, signal syscall.Signal) {
	g.signalLockedUsing(member, signal, func(delivered func()) error {
		if member != nil {
			return signalNativeMemberTree(member, signal, delivered)
		}
		return signalWorkerSession(g.supervisor.Process.Pid, signal, delivered)
	})
}

func (g *nativeGroup) signalLockedUsing(member *nativeMember, signal syscall.Signal, deliver func(func()) error) {
	for _, m := range g.members {
		if member == nil || member == m {
			if m.exitObservation == nil {
				m.exitObservation = new(nativeExitObservation)
			}
			m.exitObservation.mu.Lock()
			defer m.exitObservation.mu.Unlock()
			if m.exitObservation.exit != nil {
				m.Exit = m.exitObservation.exit
			}
		}
	}
	if member != nil && member.Exit != nil {
		return
	}
	// Persist delivery before the session sweep can observe/reap a stopped
	// member. A later descendant error must not erase successful group delivery.
	_ = deliver(func() {
		g.recordSignalLocked(member, signal)
	})
}

func (g *nativeGroup) recordSignalLocked(member *nativeMember, signal syscall.Signal) {
	clock := g.worker.Clock
	if clock == nil {
		clock = RealClock{}
	}
	at := clock.Now().UTC()
	name := "TERM"
	if signal == syscall.SIGKILL {
		name = "KILL"
	}
	record := deliveredSignal{Signal: name, At: at, Shutdown: g.p.shutdown, OwnerStop: g.p.ownerStop, BeforeExit: true}
	prior := g.p.outcome.Signals
	g.p.outcome.Signals = append(append([]deliveredSignal(nil), prior...), record)
	changed := map[*nativeMember][]deliveredSignal{}
	for _, m := range g.members {
		if (member == nil || member == m) && m.PID != 0 && m.Exit == nil {
			changed[m] = m.Signals
			m.Signals = append(append([]deliveredSignal(nil), m.Signals...), record)
		}
	}
	if g.saveLocked() != nil {
		g.p.outcome.Signals = prior
		for m, signals := range changed {
			m.Signals = signals
		}
	}
}

// Snapshot the member that ended execution before cleanup signals any sibling.
func (g *nativeGroup) outcomeLocked(runErr error, stage bool) (facts memberOutcome) {
	defer func() {
		facts.Infrastructure = append(append([]infrastructureFact(nil), facts.Infrastructure...), g.p.outcome.Infrastructure...)
		facts.RSSLimit = g.p.outcome.RSSLimit
	}()
	for _, m := range g.members {
		if m.Name != "main" && m.Exit != nil && (g.main == nil || g.main.Exit == nil || m.Exit.ObservedAt.Before(g.main.Exit.ObservedAt)) {
			r := classifyAttemptOutcome(Result{}, attemptCause{memberOutcome: m.memberOutcome})
			if !r.Interrupted {
				return m.memberOutcome
			}
		}
	}
	if g.main != nil && g.main.Exit != nil {
		return g.main.memberOutcome
	}
	facts = g.p.outcome
	facts.Infrastructure = nil
	if runErr != nil {
		facts.Exit = &memberExit{Status: 1, ObservedAt: time.Now().UTC()}
		if stage {
			facts.Signals = nil
		}
	}
	return facts
}

func (g *nativeGroup) recordInfrastructure(kind, member, port string, cause error) error {
	g.p.mu.Lock()
	defer g.p.mu.Unlock()
	return g.recordInfrastructureLocked(kind, member, port, cause)
}
func (g *nativeGroup) recordInfrastructureLocked(kind, member, port string, cause error) error {
	group := 0
	if g.supervisor != nil {
		group = g.supervisor.Process.Pid
	}
	prior := g.p.outcome.Infrastructure
	g.p.outcome.Infrastructure = append(append([]infrastructureFact(nil), prior...), infrastructureFact{Kind: kind, At: time.Now().UTC(), Member: member, Port: port, Group: group, Predicate: launchFailurePredicate(kind, cause), Admission: admissionDetail(cause, g.p.job)})
	if err := g.saveLocked(); err != nil {
		g.p.outcome.Infrastructure = prior
		return errors.Join(cause, err)
	}
	return cause
}

func (w Worker) startNativeGroup(s *workerStore, j Job, reservation nativeLaunchCustody, logFlags int, memory *memoryAttempt, env map[string]string, mainEnvironment string, releases ...func()) (*process, error) {
	identity := reservation.ProcessID
	logName := identity + ".log"
	if j.Spec.ephemeral() {
		logName = ephemeralLogName(j)
		if err := os.MkdirAll(filepath.Join(s.dir, filepath.Dir(logName)), 0700); err != nil {
			return nil, err
		}
	}
	output, err := openCommandOutput(s.dir, logName, j.Spec.Logs, logFlags)
	if err != nil {
		return nil, err
	}
	if j.Spec.Logs == "none" {
		logName = ""
	}
	assigned := j
	assigned.ExecutionEvidence = nil
	assigned.LaunchTimings = w.launchTiming.snapshot()
	s.state.Job = &assigned
	s.state.Identity = identity
	s.state.Log = logName
	s.state.Offset = 0
	s.state.Pending = 0
	s.state.Result = nil
	s.state.OperatorStopped = false
	p := &process{checkpointStopDir: s.dir, stopAdmission: w.stopAdmission, stopGrace: w.AcceleratorStopGrace, xpu: w.Machine.GPU == "xpu" && !j.Spec.Needs.cpuOnly(), job: j, done: make(chan workerFinish, 1), savePriorityStop: s.priorityStopRecorder()}
	// Preparation cancellation owns only the initial gated supervisor. Once
	// registered, process control owns running-group stops (provisional yield
	// directives must not cancel a running group before stop authorization).
	ctx, cancel := context.WithCancel(context.Background())
	g := &nativeGroup{p: p, worker: w, dir: s.dir, identity: identity, session: s.state.Session, ctx: ctx, cancel: cancel, memory: memory, custody: workerState{Identity: identity, Accelerator: !j.Spec.Needs.cpuOnly(), StopGrace: acceleratorStopGrace(w.AcceleratorStopGrace), Groups: map[int]map[int]string{}}}
	g.custody.CustodyID = reservation.CustodyID
	p.native = g
	// Preparation cancellation runs before process control takes p.mu. Once
	// registered, g.ctx must be cancelled by stopLocked under that mutex, after
	// which outcome capture sees the corresponding stop/delivery receipt.
	p.cancelStart = w.cancelStart
	if memory != nil {
		g.custody.Cgroup = memory.path
	}
	s.state.Cgroup = g.custody.Cgroup
	if err := g.setupMemory(); err != nil {
		cancel()
		output.Close()
		return nil, err
	}
	w.launchTiming.enter(launchSupervisor)
	writer, err := g.startSupervisor(s, env)
	if err != nil {
		cancel()
		output.Close()
		return nil, err
	}
	if w.control != nil {
		w.control.set(p)
	}
	// The supervisor is now registered with process control. Group stops cancel
	// later member handshakes without depending on the preparation actor.
	g.worker.launchCtx = g.ctx
	p.resources = w.observeResources(p, memory, time.Time{})
	// A port-collision retry replaces the supervisor and its process group.
	finishMemory := w.observeAttemptMemory(memory, j, func() []int {
		p.mu.Lock()
		defer p.mu.Unlock()
		return []int{g.supervisor.Process.Pid}
	}, p)
	finishDisk := w.watchPayloadDisk(p, s.dir)
	go func() {
		defer cancel()
		for _, release := range releases {
			if release != nil {
				defer release()
			}
		}
		var runErr error
		var stage bool
		for groupAttempt := 0; groupAttempt < nativeBindAttempts; groupAttempt++ {
			runErr, stage = g.run(j, env, mainEnvironment, output)
			if !errors.Is(runErr, errNativePortCollision) || groupAttempt+1 == nativeBindAttempts {
				break
			}
			w.launchTiming.enter(launchRetry)
			// No advertised endpoint may change while an old consumer survives.
			// Keep custody until the entire old group is verified empty.
			if err := g.cleanupProcesses(writer, true); err != nil {
				runErr = errors.Join(runErr, err)
				break
			}
			if err := g.memoryFailure(); err != nil {
				runErr = err
				break
			}
			w.launchTiming.enter(launchSupervisor)
			writer, runErr = g.startSupervisor(nil, env)
			if runErr != nil {
				break
			}
		}
		diskStop := finishDisk()
		w.launchTiming.finish("")
		defer func() {
			for _, release := range g.releases {
				release()
			}
		}()
		p.waitStopGrace(w.Clock, g.supervisor.Process.Pid, g.supervisor.Process.Pid)
		p.mu.Lock()
		independentFailure := g.independentMemberFailureLocked()
		forced, polite := p.killed, p.polite
		stage = stage || g.stageFailure
		facts := g.outcomeLocked(runErr, stage)
		if independentFailure && errors.Is(runErr, errWorkerMemory) {
			facts.Infrastructure = slices.DeleteFunc(facts.Infrastructure, func(f infrastructureFact) bool { return f.Kind == launchRefused && f.Predicate == "memory_capacity" })
		}
		p.mu.Unlock()
		groupErr := g.cleanupProcesses(writer, false)
		p.mu.Lock()
		forced = forced || p.killed
		p.mu.Unlock()
		peak := finishMemory()
		resources := withExitCPU(p.resources.finish(), g.supervisor.ProcessState)
		oom := g.memoryFailure()
		// A failed graceful drain retains custody. Do not bypass it through
		// memory.cleanup's unconditional cgroup.kill on the error path.
		cleanup := groupErr
		if groupErr == nil {
			cleanup = memory.cleanup(w.Clock)
		}
		cleanup = errors.Join(cleanup, g.save())
		if cleanup == nil {
			s.releaseSharedInputs()
		}
		persist := errors.Join(syncCommandOutput(output), output.Close())
		// Cleanup uncertainty holds custody, not the successful payload result.
		r := Result{LaunchTimings: w.launchTiming.snapshot(), ExecutionEvidence: safeExecutionEvidence(j.ExecutionEvidence, j.Attempt), Resources: resources, MemoryPeak: peak, Machine: w.Machine.ID, Session: g.session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Success: runErr == nil && oom == nil && persist == nil, Forced: forced, PoliteStop: polite, ReleasePending: cleanup != nil}
		if runErr != nil {
			r.Error = nativeAttemptError(j, runErr.Error())
			r.ExecutionCause = runtimeDiagnostic(runtimeErrorFor("command", runErr))
			if errors.Is(runErr, errWorkerMemory) && !independentFailure {
				r.ExecutionCause = &RuntimeCause{Operation: "launch", Class: "resource_limit"}
			} else if stage && r.ExecutionCause.Class == "io_error" && r.ExecutionCause.Finalization == nil {
				r.ExecutionCause.Class = "stage_failed"
			}
		}
		if oom != nil {
			r.Error = oom.Error()
			r.ExecutionCause = &RuntimeCause{Operation: "command", Class: "resource_limit"}
			if errors.Is(oom, errMemoryPoolExhausted) {
				r.ExecutionCause.Class = "memory_pressure"
			}
		}
		if cleanup != nil {
			if r.Success {
				r.Error = "cleanup uncertain: " + cleanup.Error()
			} else {
				r.Error = errors.Join(runErr, cleanup).Error()
			}
			r.CleanupCause = runtimeDiagnostic(runtimeErrorFor("process_group", cleanup))
		}
		if persist != nil {
			r.Success = false
			r.Error = errors.Join(runErr, persist).Error()
			r.CleanupCause = runtimeDiagnostic(runtimeErrorFor("persist", persist))
			if runErr == nil && oom == nil {
				r = finalizationResult(r, "log_persistence", "", persist, true)
				zero := 0
				r.ExecutionCause.Finalization.CommandExitCode = &zero
			}
		}
		if j.Spec.Program != nil {
			main := g.members[len(g.members)-1]
			if main.cmd != nil {
				collectProgramUsage(&r, main.cmd.ProcessState, programUsageFile(g.dir, identity))
			}
		}
		// Control delivery can record a priority stop while cleanup drains the
		// group. Retain that provenance, but keep the selected member facts from
		// before cleanup so its signals cannot rewrite an independent exit.
		p.mu.Lock()
		if main := g.main; main != nil {
			var commandExit *memberExit
			if main.execReleased && main.Exit != nil && main.cmd.ProcessState != nil {
				commandExit = main.Exit
			}
			r.StopTimeline = commandStopTimeline(main.Signals, commandExit)
		}
		r = classifyAttemptOutcome(r, attemptCause{PriorityStop: p.priorityStop, memberOutcome: facts, OutOfMemory: r.OutOfMemory || oom != nil && strings.Contains(oom.Error(), "exceeded its ")})
		p.mu.Unlock()
		if r.Success && g.warmUnsettled.Load() {
			// Main exited cleanly at the worker's end of work. Report the
			// interruption so the queue requeues the unsettled tail.
			r.Success, r.Interrupted, r.ExecutionCause = false, true, warmSettleCause()
			r.Error = r.ExecutionCause.String()
		}
		r.StoragePeak = w.storageObserver.finish()
		r = withPayloadDiskPressure(r, diskStop)
		if r.Success {
			if e := w.publishExtensionFiles(j, attemptStorageRoot(j, g.dir)); e != nil {
				r = finalizationResult(r, "output_publication", "", e, true)
			}
		}
		saveErr := saveWorkerJSON(g.dir, identity+".result.json", r)
		p.done <- workerFinish{result: r, err: saveErr}
	}()
	return p, nil
}

// Network handshakes must not occupy the process mutex: the control loop and
// actor need it even on an ordinary grace tick, before a stop event arrives.
// This owner alone changes launch identity. After reacquiring, a stop that
// arrived during the request fences fork/exec and the owner cleans its exact
// locally retained process custody before returning.
func (g *nativeGroup) handshakeLocked(call func() error) error {
	g.p.mu.Unlock()
	err := call()
	g.p.mu.Lock()
	if err != nil {
		return err
	}
	return g.ctx.Err()
}

// Start a new anchor only after the previous group has been verified empty.
// Persist intent and kernel birth custody before permitting any member exec.
// Only the initial launch updates worker state; later groups remain in the same
// durable attempt custody so the worker loop retains sole ownership of state.
func (g *nativeGroup) startSupervisor(s *workerStore, env map[string]string) (*os.File, error) {
	g.p.mu.Lock()
	defer g.p.mu.Unlock()
	if err := g.ctx.Err(); err != nil {
		return nil, err
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	cmd := exec.Command("/bin/sh", "-c", `trap '' TERM; while read line; do :; done`, "myce-supervisor-"+g.identity)
	cmd.Stdin = reader
	cmd.Env = inheritedProcessSessionEnvironment(environmentList(jobBaseEnvironment()))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	work := attemptStorageRoot(g.p.job, g.dir)
	g.namespace = nil
	if !nativeUnsandboxed(&g.p.job) {
		g.worker.nativeCI = nativeCIRequired(&g.p.job)
		g.worker.nativeEphemeral = g.p.job.Spec.ephemeral()
		done := g.worker.launchTiming.within(launchSandbox)
		g.namespace, err = g.worker.prepareNativeGroupIsolation(cmd, g.dir, work, env, g.p.job.Spec.Needs.Network)
		done()
	}
	if err != nil {
		writer.Close()
		return nil, err
	}
	published := false
	defer func() {
		if !published {
			g.namespace.close()
		}
	}()
	if s != nil {
		s.state.PID = 0
		s.state.LaunchPending = true
		err = s.save()
	}
	if err == nil {
		err = saveWorkerJSON(g.dir, "attempt-"+g.identity+".json", g.custody)
	}
	launch := HostLaunch{Machine: g.worker.Machine.ID, Session: g.session, Kind: "batch", Key: g.p.job.ID, Attempt: strconv.Itoa(g.p.job.Attempt)}
	if err == nil && !g.worker.compactNativeLaunch {
		err = g.handshakeLocked(func() error { return g.worker.authorizeLaunch(launch) })
		if err != nil {
			if s != nil {
				err = s.startFailure(g.p.job, launchRefused, err)
			} else {
				err = g.recordInfrastructureLocked(launchRefused, "control", "", err)
			}
		}
	}
	if err == nil {
		if s == nil {
			g.custody.CustodyID = ID()
		}
		err = g.saveLocked()
	}
	if err == nil {
		err = g.handshakeLocked(func() error {
			if g.worker.compactNativeLaunch {
				c := nativeLaunchCustody{ProcessID: g.identity, CustodyID: g.custody.CustodyID, Phase: "reserved"}
				if s != nil {
					return g.worker.reserveInitialNativeLaunch(s, g.p.job, launch, c)
				}
				return g.worker.authorizeLaunchWithCustody(g.worker.launchContext(), launch, &c)
			}
			return g.worker.reportNativeCustody(g.p.job, g.session, g.identity, g.custody.CustodyID, "reserved")
		})
		if err != nil && g.worker.compactNativeLaunch && s == nil {
			err = g.recordInfrastructureLocked(launchRefused, "control", "", err)
		}
	}
	if err == nil {
		if s != nil {
			s.nativeLaunchRetry = nil
		}
		err = cmd.Start()
		if err != nil {
			if s != nil {
				err = s.startFailure(g.p.job, launchFailed, err)
			} else {
				err = g.recordInfrastructureLocked(launchFailed, "control", "", err)
			}
		}
	}
	if err != nil {
		writer.Close()
		return nil, err
	}
	abort := func(e error) (*os.File, error) {
		_ = signalWorkerGroup(cmd.Process.Pid, syscall.SIGKILL)
		writer.Close()
		_ = cmd.Wait()
		if groupErr := waitWorkerGroup(cmd.Process.Pid, g.worker.Clock); groupErr != nil {
			return nil, errors.Join(e, fmt.Errorf("%w: %v", errWorkerReleasePending, groupErr))
		}
		return nil, e
	}
	if err = applySharedHostPriority(cmd.Process.Pid, g.worker.Machine.SharedHost); err != nil {
		return abort(err)
	}
	birth, err := processBirth(cmd.Process.Pid)
	if err != nil {
		return abort(err)
	}
	if s != nil {
		g.custody.PID = cmd.Process.Pid
		g.custody.Birth = birth
	}
	g.custody.Groups[cmd.Process.Pid] = map[int]string{cmd.Process.Pid: birth}
	if err = saveWorkerJSON(g.dir, "attempt-"+g.identity+".json", g.custody); err != nil {
		return abort(err)
	}
	if g.worker.compactNativeLaunch {
		g.custodyStart = &nativeLaunchCustody{ProcessID: g.identity, CustodyID: g.custody.CustodyID, Phase: "started", SupervisorPID: cmd.Process.Pid, SupervisorBirth: birth}
	} else if err = g.handshakeLocked(func() error {
		return g.worker.reportNativeCustody(g.p.job, g.session, g.identity, g.custody.CustodyID, "started", cmd.Process.Pid)
	}); err != nil {
		return abort(err)
	}
	if err = g.control.attach(cmd.Process.Pid); err != nil {
		return abort(err)
	}
	done := g.worker.launchTiming.within(launchSandbox)
	err = g.namespace.activate(g.ctx, writer, cmd.Process.Pid)
	done()
	if err != nil {
		return abort(err)
	}
	if s != nil {
		s.state.PID = cmd.Process.Pid
		s.state.LaunchPending = false
		if err = s.save(); err != nil {
			return abort(err)
		}
		g.p.cmd = cmd
	}
	g.supervisor = cmd
	g.p.outcome = memberOutcome{} // New members cannot inherit a previous group's probe facts.
	g.members = nil
	g.custody.StopAt = nil // The previous group is verified empty before retry.
	for _, side := range g.p.job.Spec.Run.Sidecars {
		g.members = append(g.members, &nativeMember{Name: side.Name, Phase: "intent", MemoryGB: side.MemoryGB})
	}
	g.members = append(g.members, &nativeMember{Name: "main", Phase: "intent", MemoryGB: g.p.job.Spec.Run.MemoryGB})
	for _, m := range g.members {
		m.memory = g.memberMemory[m.Name]
		if m.memory != nil {
			m.Cgroup = m.memory.path
		}
	}
	if err = g.saveLocked(); err != nil {
		return abort(err)
	}
	published = true
	return writer, nil
}

func (g *nativeGroup) cleanupProcesses(writer *os.File, retry bool) error {
	// stopLocked can check the pinned anchor under p.mu (via memberFailure), so
	// closing it must hold the same lock to avoid reading a closed or reused fd.
	defer func() {
		g.p.mu.Lock()
		g.namespace.close()
		g.p.mu.Unlock()
	}()
	g.p.mu.Lock()
	graceful := !g.p.job.Spec.Needs.cpuOnly() && !g.p.userCancel
	g.p.mu.Unlock()
	if graceful && retry {
		// A bind retry drains this group without cancelling the attempt's next
		// preparation. External stops still cancel g.ctx and forbid relaunch.
		g.p.mu.Lock()
		deadline := g.worker.Clock.Now().Add(acceleratorStopGrace(g.worker.AcceleratorStopGrace))
		g.custody.StopAt = &deadline
		persistErr := g.saveLocked()
		g.signalLocked(nil, syscall.SIGTERM)
		termErr := g.memory.termOutsideGroups(map[int]bool{g.supervisor.Process.Pid: true})
		g.p.mu.Unlock()
		if termErr != nil {
			return termErr
		}
		if persistErr != nil {
			return persistErr
		}
		tick := time.NewTicker(10 * time.Millisecond)
		for g.worker.Clock.Now().Before(deadline) {
			members, err := workerGroupMembers(g.supervisor.Process.Pid)
			populated, populationErr := g.memory.outsideGroups(map[int]bool{g.supervisor.Process.Pid: true}, false)
			if err == nil && populationErr == nil && !populated && (len(members) == 0 || len(members) == 1 && members[0] == g.supervisor.Process.Pid) {
				break
			}
			<-tick.C
		}
		tick.Stop()
	} else if graceful {
		g.p.stop(g.worker.Clock.Now(), acceleratorStopGrace(g.worker.AcceleratorStopGrace), false)
		g.p.waitStopGrace(g.worker.Clock, g.supervisor.Process.Pid, g.supervisor.Process.Pid)
	}
	// Cancellation may arrive while the normal completion path starts its
	// group stop. Recheck after that wait, which cancellation can end early.
	g.p.mu.Lock()
	cancelGPU := !g.p.job.Spec.Needs.cpuOnly() && g.p.userCancel
	g.p.mu.Unlock()
	if cancelGPU {
		if err := g.drainCancelledSidecars(); err != nil {
			return err
		}
	}

	// If only the anchor remains, let EOF end it without signaling an exited payload.
	g.p.mu.Lock()
	groupStop := g.p.stopGroup
	g.p.mu.Unlock()
	members, err := workerGroupMembers(g.supervisor.Process.Pid)
	if groupStop && err == nil && len(members) == 1 && members[0] == g.supervisor.Process.Pid && writer != nil {
		writer.Close()
		_ = g.supervisor.Wait()
	}

	// Retain the cgroup reservation, but kill and verify its entire subtree,
	// including descendants that left the process group, before relaunching.
	cleanup := errors.Join(g.memory.stop(g.worker.Clock), cleanupAttemptGroups(workerState{Groups: g.custody.Groups}, g.worker.Clock))
	if writer != nil {
		writer.Close()
	}
	if cleanup != nil {
		return cleanup
	}
	for _, m := range g.members {
		if m.done != nil {
			<-m.done
			g.p.mu.Lock()
			m.Phase = "exited"
			code := m.cmd.ProcessState.ExitCode()
			m.ExitCode = &code
			if m.signalTarget != nil {
				m.signalTarget.Close()
				m.signalTarget = nil
			}
			g.p.mu.Unlock()
		}
	}
	if g.supervisor != nil {
		_ = g.supervisor.Wait()
	}
	if err := g.save(); err != nil {
		return err
	}
	if retry {
		return g.worker.reportNativeCustody(g.p.job, g.session, g.identity, g.custody.CustodyID, "released")
	}
	return nil
}

func environmentList(env map[string]string) []string {
	keys := slices.Sorted(maps.Keys(env))
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if jobEnvironmentValueAllowed(k, env[k]) {
			out = append(out, k+"="+env[k])
		}
	}
	return out
}

func (g *nativeGroup) launch(m *nativeMember, argv []string, env map[string]string, dir string, output *os.File, warmFD ...*os.File) error {
	timing := g.worker.launchTiming
	if m.Name == "main" {
		timing.enter(launchSupervisor)
	}
	if err := g.worker.verifyDevice(); err != nil {
		return g.recordInfrastructure(launchRefused, m.Name, "", err)
	}
	l := HostLaunch{Machine: g.worker.Machine.ID, Session: g.session, Kind: "batch", Key: g.p.job.ID, Attempt: strconv.Itoa(g.p.job.Attempt)}
	if len(g.members) > 1 {
		l.NativeStartup = "continuation"
		if m == g.members[0] {
			l.NativeStartup = "first_member"
		}
		// This is evidence for an extra startup charge after a refusal.
		// Never deduct it from the live demand or the competing ledger.
		if peak := g.memory.peak(); peak != nil {
			l.NativeResidentGB = peak.HostGB
		}
	}
	main := m.Name == "main"
	if main || g.worker.compactNativeLaunch {
		// Gated processes still need local admission before fork. For negotiated
		// launches the queue rechecks placement after birth custody is saved.
		if err := g.worker.checkAvailability(); err != nil {
			return g.recordInfrastructure(launchRefused, m.Name, "", err)
		}
		if err := g.worker.checkLocalBatchAdmission(l); err != nil {
			return g.recordInfrastructure(launchRefused, m.Name, "", err)
		}
		if !g.worker.compactNativeLaunch {
			if err := g.worker.authorizeStart(g.p.job, g.session, g.dir); err != nil {
				return g.recordInfrastructure(launchRefused, m.Name, "", err)
			}
		}
	} else if err := g.worker.authorizeLaunch(l); err != nil {
		return g.recordInfrastructure(launchRefused, m.Name, "", err)
	}
	g.p.mu.Lock()
	defer g.p.mu.Unlock()
	if err := g.ctx.Err(); err != nil {
		return err
	}
	command := argv[0]
	if !strings.Contains(command, "/") {
		for _, bin := range filepath.SplitList(env["PATH"]) {
			candidate := filepath.Join(bin, command)
			if st, e := os.Stat(candidate); e == nil && !st.IsDir() && st.Mode()&0111 != 0 {
				command = candidate
				break
			}
		}
	} else if !filepath.IsAbs(command) {
		command = filepath.Join(dir, command)
	}
	args := append([]string{"-c", `read gate || exit 125; exec "$@" < /dev/null`, "myce-member-" + m.Name, command}, argv[1:]...)
	cmd := exec.Command("/bin/sh", args...)
	cmd.Dir = dir
	env = maps.Clone(env)
	delete(env, warmPieceFD)
	if main && len(warmFD) == 1 {
		// The native namespace uses 3/4 for its launch receipts.
		cmd.ExtraFiles = []*os.File{nil, nil, warmFD[0]}
		env[warmPieceFD] = strconv.Itoa(warmBootstrapFD)
	}
	bound, e := g.worker.deviceEnvironment()
	if e != nil {
		return e
	}
	for k, v := range bound {
		env[k] = v
	}
	for k, v := range placementEnvironment(g.worker.Machine) {
		env[k] = v
	}
	delete(env, "MYCE_TOKEN")
	// Helpers and main cannot replace the attempt's temp path through authored env.
	work := attemptStorageRoot(g.p.job, g.dir)
	tempSpool := g.dir
	if g.p.job.Spec.ephemeral() {
		tempSpool = "" // Never create an alias outside the verified private tree.
		// Reapply after sidecar env and environment activation; no helper can
		// redirect HOME/checkpoint/progress writes outside this attempt.
		env["HOME"] = filepath.Join(work, ".home")
		env["MYCE_CHECKPOINT_DIR"] = filepath.Join(ephemeralRoot(g.dir, g.p.job), "checkpoint")
		env["MYCE_PROGRESS_FILE"] = applicationProgressFile(g.dir, g.p.job)
		// Program usage is unsupported. An authored helper value must not
		// create an additional writable grant outside the cleanup inventory.
		delete(env, "MYCE_USAGE_FILE")
	}
	tmp, err := attemptTempDir(tempSpool, work)
	if err != nil {
		return g.recordInfrastructure(launchRefused, m.Name, "", err)
	}
	env["TMPDIR"], env["TMP"], env["TEMP"] = tmp, tmp, tmp
	env["MYCE_SCRATCH_DIR"] = filepath.Join(work, ".scratch")
	if m.memory != nil {
		env["MYCE_MEMORY_LIMIT_BYTES"] = strconv.FormatInt(m.memory.bytes, 10)
	}
	if os.Getenv(processSessionVariable) != "" {
		env[processSessionVariable] = "1"
	}
	cmd.Env = inheritedProcessSessionEnvironment(environmentList(env))
	cmd.Args = append(slices.Clone(cmd.Args[:4]), sharedHostCommand(environmentCommand(cmd.Args[4:], cmd.Env), g.worker.Machine.SharedHost)...)
	done := timing.within(launchSandbox)
	err = g.metricWorker().isolateNativeAttempt(&g.p.job, g.namespace, cmd, g.dir, work, env, g.isolationPorts, m.Name == "main")
	done()
	if err != nil {
		return err
	}
	cmd.Stdout = output
	cmd.Stderr = output
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: g.supervisor.Process.Pid}
	reader, writer, err := os.Pipe()
	if err != nil {
		return err
	}
	defer reader.Close()
	defer writer.Close()
	cmd.Stdin = reader
	if err = g.saveLocked(); err != nil {
		return err
	}
	m.PayloadStartedAt = g.worker.Clock.Now()
	if err = cmd.Start(); err != nil {
		return g.recordInfrastructureLocked(launchFailed, m.Name, "", err)
	}
	m.cmd = cmd
	m.PID = cmd.Process.Pid
	m.Phase = "gated"
	m.done = make(chan struct{})
	m.exitObservation = new(nativeExitObservation)
	commandStartedAt := m.PayloadStartedAt
	go func() {
		waitErr := cmd.Wait()
		observed := m.exitObservation.observe(cmd, g.worker.Clock)
		var checkpointStorage *CheckpointStorageEvidence
		if observed.Status != 0 {
			checkpointStorage = g.worker.checkpointFailure(env["MYCE_CHECKPOINT_DIR"], commandStartedAt, g.worker.Clock.Now())
		}
		saveErr := collectPublishedExit(observed, func(exit *memberExit) error {
			g.p.mu.Lock()
			defer g.p.mu.Unlock()
			m.err = waitErr
			m.Exit = exit
			m.CheckpointStorage = checkpointStorage
			return g.saveLocked()
		}, func(exit *memberExit) {
			g.p.mu.Lock()
			scope := g.memberSignalCapture(m)
			g.p.mu.Unlock()
			g.worker.captureSignalEvidencePID(scope.PID, cmd.Dir, exit, true, scope)
		})
		g.p.mu.Lock()
		if saveErr != nil {
			if waitErr == nil && observed.Status == 0 {
				// Receipt persistence is a post-exit failure, not a payload exit.
				cause := runtimeDiagnostic(finalizationErrorFor("receipt_persistence", "", saveErr))
				zero := 0
				cause.Finalization.CommandExitCode = &zero
				saveErr = &runtimeError{diagnostic: *cause, cause: saveErr}
			}
			m.err = errors.Join(waitErr, saveErr)
		}
		g.p.mu.Unlock()
		close(m.done)
	}()
	if err = applySharedHostPriority(m.PID, g.worker.Machine.SharedHost); err != nil {
		return err
	}
	m.Birth, err = processBirth(m.PID)
	if err != nil {
		return err
	}
	g.custody.Groups[g.supervisor.Process.Pid][m.PID] = m.Birth
	if err = g.saveLocked(); err != nil {
		return err
	}
	if err = m.memory.attach(m.PID); err != nil {
		return err
	}
	if err = g.saveLocked(); err != nil {
		return err
	}
	if err = g.handshakeLocked(func() error {
		if !g.worker.compactNativeLaunch {
			return g.worker.authorizeLaunch(l)
		}
		if main {
			return g.worker.authorizeStartWithCustody(g.p.job, g.session, g.custodyStart, g.dir)
		}
		return g.worker.authorizeLaunchWithCustody(g.worker.launchContext(), l, g.custodyStart)
	}); err != nil {
		return g.recordInfrastructureLocked(launchRefused, m.Name, "", err)
	}
	// Mark before opening the gate: a failed write/handshake can still let
	// authored code execute. Preserve this across whole-group bind retries.
	if e := g.p.job.ExecutionEvidence; e != nil {
		if m.Name == "main" {
			e.Main = executionMayHaveRun
		} else {
			e.Sidecars = executionMayHaveRun
		}
	}
	if m.Name == "main" {
		timing.enter(launchPayload)
	}
	if err = g.releaseMember(m, writer); err != nil {
		return err
	}
	m.execReleased = true
	if m.Name == "main" {
		g.main = m
		timing.finish(launchGateReleased)
	}
	m.Phase = "running"
	return g.saveLocked()
}

func (g *nativeGroup) memberFailure(except ...*nativeMember) error {
	for _, m := range g.members {
		if m.Name == "main" || m.done == nil || len(except) > 0 && m == except[0] {
			continue
		}
		select {
		case <-m.done:
			err := fmt.Errorf("native sidecar %s exited before main: %v", m.Name, m.err)
			if anchorErr := g.namespace.checkAnchor(); anchorErr != nil && g.ctx.Err() == nil {
				return errors.Join(err, anchorErr)
			}
			return err
		default:
		}
	}
	return nil
}

func (g *nativeGroup) independentMemberFailure() bool {
	g.p.mu.Lock()
	defer g.p.mu.Unlock()
	return g.independentMemberFailureLocked()
}

// Observe the same recorded exit snapshot as outcomeLocked. A waiter publishes
// Exit before closing done; that channel is cleanup completion, not outcome proof.
func (g *nativeGroup) independentMemberFailureLocked() bool {
	// Control and persistence can hold p.mu after Wait observes an exit. Import
	// the existing observation arbiter before deriving either outcome decision,
	// using the same p.mu -> observation.mu order as signalLockedUsing.
	for _, m := range g.members {
		if m.exitObservation == nil {
			continue
		}
		m.exitObservation.mu.Lock()
		if m.exitObservation.exit != nil {
			m.Exit = m.exitObservation.exit
		}
		m.exitObservation.mu.Unlock()
	}
	for _, m := range g.members {
		if m.Name == "main" || !m.execReleased || m.Exit == nil {
			continue
		}
		r := classifyAttemptOutcome(Result{}, attemptCause{memberOutcome: m.memberOutcome})
		if !r.Interrupted {
			return true
		}
	}
	return false
}

func (g *nativeGroup) run(j Job, base map[string]string, mainEnvironment string, output *os.File) (error, bool) {
	if j.Spec.warmPieces() && j.FanOut.Next == len(j.Spec.FanOut.Pieces) {
		var err error
		if g.worker.compactNativeLaunch {
			err = g.worker.authorizeStartWithCustody(j, g.session, g.custodyStart, g.dir)
		} else {
			err = g.worker.authorizeStart(j, g.session, g.dir)
		}
		return err, false
	}
	g.worker.launchTiming.enter(launchSidecarEnv)
	// Acquire all helper environments before starting any payload; hold cache use
	// protections until every member has exited (the outer goroutine defers release).
	roots := map[string]string{}
	for _, side := range j.Spec.Run.Sidecars {
		root, release, err := g.sidecarEnvironment(j, side, mainEnvironment)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				err = g.recordInfrastructure(environmentFailed, side.Name, "", err)
			}
			return err, false
		}
		roots[side.Name] = root
		if release != nil {
			g.releases = append(g.releases, release)
		}
	}
	g.worker.launchTiming.enter(launchSidecars)
	reservations := map[string]net.Listener{}
	defer func() {
		for _, l := range reservations {
			l.Close()
		}
	}()
	env := maps.Clone(base)
	g.isolationPorts = nil
	setPort := func(side NativeSidecar, l net.Listener) {
		port := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
		g.isolationPorts = append(g.isolationPorts, port)
		key := strings.ToUpper(strings.NewReplacer("-", "_", ".", "_").Replace(side.Name))
		env["MYCE_SIDECAR_"+key+"_PORT"] = port
		env["MYCE_SIDECAR_"+key+"_URL"] = "http://127.0.0.1:" + port
	}
	replacer := func() *strings.Replacer {
		pairs := []string{}
		for _, side := range j.Spec.Run.Sidecars {
			if side.Port != nil {
				key := strings.ToUpper(strings.NewReplacer("-", "_", ".", "_").Replace(side.Name))
				pairs = append(pairs, "{sidecars."+side.Name+".url}", env["MYCE_SIDECAR_"+key+"_URL"], "{sidecars."+side.Name+".port}", env["MYCE_SIDECAR_"+key+"_PORT"])
			}
		}
		return strings.NewReplacer(pairs...)
	}
	for _, side := range j.Spec.Run.Sidecars {
		if side.Port != nil {
			l, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(*side.Port)))
			if err != nil {
				if errors.Is(err, syscall.EADDRINUSE) {
					return g.recordInfrastructure(launchFailed, side.Name, strconv.Itoa(*side.Port), fmt.Errorf("sidecar %s port: %w", side.Name, errNativePortCollision)), false
				}
				return fmt.Errorf("sidecar %s port: %w", side.Name, err), true
			}
			reservations[side.Name] = l
			setPort(side, l)
		}
	}
	for i, side := range j.Spec.Run.Sidecars {
		if err := g.memberFailure(); err != nil {
			g.p.mu.Lock()
			stopped := g.p.stopped || g.p.killed
			g.p.mu.Unlock()
			return err, !stopped || g.independentMemberFailure()
		}
		replace := replacer()
		memberEnv := maps.Clone(env)
		// Helpers inherit main's environment, but not main's authored env variables.
		base := jobBaseEnvironment()
		for k := range j.Spec.Run.Env {
			delete(memberEnv, k)
			if value, ok := base[k]; ok {
				memberEnv[k] = value
			}
		}
		port := ""
		if l := reservations[side.Name]; l != nil {
			port = strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
			l.Close()
			delete(reservations, side.Name)
			memberEnv["MYCE_SIDECAR_PORT"] = port
			memberEnv["MYCE_SIDECAR_URL"] = "http://127.0.0.1:" + port
		}
		r := strings.NewReplacer("{port}", port)
		for k, v := range side.Env {
			memberEnv[k] = r.Replace(replace.Replace(v))
		}
		if root := roots[side.Name]; root != "" && side.Environment != "" {
			if mainEnvironment != "" {
				prefix := filepath.Join(mainEnvironment, "venv", "bin") + string(os.PathListSeparator) + filepath.Join(mainEnvironment, "bin") + string(os.PathListSeparator)
				memberEnv["PATH"] = strings.TrimPrefix(memberEnv["PATH"], prefix)
			}
			bindEnvironment(memberEnv, root)
		} else if root != "" {
			// Main's authored env was removed and sidecar env may replace a
			// loader path. Restore the inherited environment's precedence.
			clearEnvironmentLibraries(memberEnv, root)
			prependEnvironmentLibraries(memberEnv, root)
		}
		// Reserved env was validated; defensive stripping also covers direct starts.
		delete(memberEnv, "MYCE_TOKEN")
		jobCPUEnvironment(memberEnv, g.worker.Machine.SharedHost, j.Spec.Needs.cores())
		reference := side.Environment
		if reference == "" {
			reference = j.Spec.Environment.Name
		}
		er := executionReplacer(j.Spec.Run.Workdir, roots[side.Name], reference, machineTarget(&g.worker.Machine))
		argv := expandArgs(expandArgs(expandArgs(side.Command, replace), r), er)
		for k, v := range memberEnv {
			memberEnv[k] = er.Replace(v)
		}
		if err := g.launch(g.members[i], argv, memberEnv, j.Spec.Run.Workdir, output); err != nil {
			return err, !errors.Is(err, context.Canceled) && !errors.Is(err, errWorkerStartAuthorization)
		}
		if side.Readiness != nil {
			g.p.mu.Lock()
			g.members[i].Phase = "waiting_ready"
			err := g.saveLocked()
			g.p.mu.Unlock()
			if err != nil {
				return err, true
			}
			if err := g.waitReady(g.members[i], port, *side.Readiness); err != nil {
				if errors.Is(err, errNativePortCollision) {
					return err, false
				}
				g.p.mu.Lock()
				stopped := g.p.stopped || g.p.killed
				g.p.mu.Unlock()
				return err, !errors.Is(err, context.Canceled) && !stopped
			}
		}
	}
	if err := g.memberFailure(); err != nil {
		g.p.mu.Lock()
		stopped := g.p.stopped || g.p.killed
		g.p.mu.Unlock()
		return err, !stopped || g.independentMemberFailure()
	}
	replace := replacer()
	// Expand the effective values: reapplying authored bytes here would undo
	// environment binding (including library precedence and pixi activation).
	for k, v := range env {
		env[k] = replace.Replace(v)
	}
	main := g.members[len(g.members)-1]
	var conn *net.UnixConn
	var child *os.File
	var fds []*os.File
	if j.Spec.warmPieces() {
		var err error
		conn, child, err = newWarmPieceChannel()
		if err != nil {
			return err, true
		}
		defer conn.Close()
		defer child.Close()
		fds = []*os.File{child}
	}
	if err := g.launch(main, expandArgs(j.Spec.Run.Command, replace), env, j.Spec.Run.Workdir, output, fds...); err != nil {
		return err, !errors.Is(err, context.Canceled) && !errors.Is(err, errWorkerStartAuthorization)
	}
	var warmDone <-chan error
	if conn != nil {
		child.Close()
		ctx, cancel := context.WithCancel(g.ctx)
		done := make(chan error, 1)
		defer func() {
			cancel()
			conn.Close()
			<-done
		}()
		warmDone = done
		go func() { done <- g.serveWarmPieces(ctx, conn, j); close(done) }()
	}
	wake := time.NewTicker(10 * time.Millisecond)
	defer wake.Stop()
	for {
		if err := g.memberFailure(); err != nil {
			g.p.mu.Lock()
			stopped := g.p.stopped || g.p.killed
			g.p.mu.Unlock()
			return err, !stopped || g.independentMemberFailure()
		}
		select {
		case err := <-warmDone:
			warmDone = nil
			if err != nil && g.ctx.Err() == nil {
				return err, true
			}
		case <-main.done:
			g.p.mu.Lock()
			stopped := g.p.stopped || g.p.killed
			g.p.mu.Unlock()
			return main.err, main.err != nil && !stopped
		case <-wake.C:
		}
	}
}

func (w Worker) verifyNativeListener(ctx context.Context, port string, group int) error {
	if w.nativeListenerProbe != nil {
		return w.nativeListenerProbe(port, group)
	}
	return verifyNativeListenerContext(ctx, port, group)
}

func (g *nativeGroup) waitReady(member *nativeMember, port string, readiness NativeReadiness) error {
	timeout, _ := time.ParseDuration(readiness.Timeout)
	deadline := g.worker.Clock.Now().Add(timeout)
	transport := &http.Transport{Proxy: nil}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 200 * time.Millisecond, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	wake := time.NewTicker(20 * time.Millisecond)
	defer wake.Stop()
	var ownershipErr error
	for {
		if err := g.memberFailure(member); err != nil {
			return err
		}
		if err := g.memberFailure(); err != nil {
			// A failed helper plus a foreign listener on its reserved port is
			// positive handoff-collision evidence, independent of exit codes/logs.
			if port != "" && errors.Is(g.verifyIsolationListener(g.ctx, port, g.supervisor.Process.Pid), errNativeForeignListener) {
				return g.recordInfrastructure(foreignPort, member.Name, port, errNativePortCollision)
			}
			return err
		}
		if err := g.ctx.Err(); err != nil {
			return err
		}
		if !g.worker.Clock.Now().Before(deadline) {
			return &runtimeError{diagnostic: RuntimeCause{Operation: "readiness", Class: "timeout"}, cause: errors.Join(errors.New("native sidecar HTTP readiness timeout"), ownershipErr)}
		}
		if handled, ready, err := g.namespace.probe(g.ctx, port, g.supervisor.Process.Pid, readiness.Path, false); handled {
			if errors.Is(err, errNativeNamespaceAnchor) {
				return err
			}
			if errors.Is(err, errNativeForeignListener) {
				return g.recordInfrastructure(foreignPort, member.Name, port, errNativePortCollision)
			}
			if ready {
				return g.memberFailure()
			}
		} else {
			req, _ := http.NewRequestWithContext(g.ctx, "GET", "http://127.0.0.1:"+port+readiness.Path, nil)
			response, err := client.Do(req)
			if err == nil {
				response.Body.Close()
				if response.StatusCode >= 200 && response.StatusCode < 300 {
					if err = g.worker.verifyNativeListener(g.ctx, port, g.supervisor.Process.Pid); err != nil {
						if errors.Is(err, errNativeForeignListener) {
							return g.recordInfrastructure(foreignPort, member.Name, port, errNativePortCollision)
						}
						// Inspection can fail transiently under load (#356). Keep
						// main gated and retry within the existing readiness budget;
						// a 2xx alone never authorizes an unverified listener.
						ownershipErr = err
					} else {
						return g.memberFailure()
					}
				}
			}
		}
		select {
		case <-g.ctx.Done():
			return g.ctx.Err()
		case <-wake.C:
		}
	}
}

func (g *nativeGroup) setupMemory() error {
	c, err := g.memory.children()
	if err != nil || c == nil {
		return err
	}
	pooled := pooledMemory(&g.p.job)
	whole := pooled || g.p.job.Spec.Needs.Memory == "auto" || g.p.job.Spec.Run.MemoryGB == 0
	for _, side := range g.p.job.Spec.Run.Sidecars {
		whole = whole || side.MemoryGB == 0
	}
	if err := g.memory.setOOMGroup(whole); err != nil {
		return err
	}
	g.control, err = c.createAttempt("control", g.memory.bytes, 0, pooled)
	if err != nil {
		return err
	}
	g.memberMemory = map[string]*memoryAttempt{}
	members := map[string]float64{"main": g.p.job.Spec.Run.MemoryGB}
	for _, side := range g.p.job.Spec.Run.Sidecars {
		members[side.Name] = side.MemoryGB
	}
	for name, gb := range members {
		bytes := g.memory.bytes
		if gb > 0 {
			bytes, err = memoryBytes(gb)
			if err != nil {
				return err
			}
		}
		leaf := name
		if name != "main" {
			leaf = "sidecar-" + name
		}
		g.memberMemory[name], err = c.createAttempt(leaf, bytes, g.worker.MemorySwapMaxBytes, pooled)
		if err != nil {
			return err
		}
	}
	return nil
}

func (g *nativeGroup) memoryFailure() error {
	for _, m := range g.members {
		if err := m.memory.localLimitFailure(); err != nil {
			return fmt.Errorf("native member %s: %w", m.Name, err)
		}
	}
	if pooledMemory(&g.p.job) && g.memory != nil && g.memory.bytes == 0 {
		return g.memory.failure()
	}
	return g.memory.localLimitFailure()
}

// Inspect durable member evidence before orphan cleanup removes kernel counters.
// Persist the classified result with a release hold so a second crash cannot
// erase the observed OOM. Startup clears the hold only after whole-group proof.
func (s *workerStore) recoverNativeCause(machine string, fs memoryFS) error {
	if s.state.Result != nil {
		return nil
	}
	data, err := os.ReadFile(filepath.Join(s.dir, "native-"+s.state.Identity+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var record struct {
		Identity string
		Members  []nativeMember
	}
	if err := json.Unmarshal(data, &record); err != nil {
		return err
	}
	if record.Identity != s.state.Identity {
		return errors.New("mismatched native outcome custody")
	}
	data, err = os.ReadFile(filepath.Join(s.dir, "attempt-"+s.state.Identity+".json"))
	if err != nil {
		return err
	}
	var custody workerState
	if err := json.Unmarshal(data, &custody); err != nil {
		return err
	}
	if custody.Identity != s.state.Identity {
		return errors.New("mismatched native attempt custody")
	}
	// Recover member own-cap failures before the attempt parent's local OOM.
	scopes := append(slices.Clone(record.Members), nativeMember{Cgroup: custody.Cgroup})
	for i, m := range scopes {
		if m.Cgroup == "" {
			continue
		}
		leaf := "main"
		if m.Name != "main" {
			leaf = "sidecar-" + m.Name
		}
		if filepath.Base(custody.Cgroup) != "attempt-"+s.state.Identity || i < len(record.Members) && m.Cgroup != filepath.Join(custody.Cgroup, leaf) {
			return errors.New("mismatched member cgroup custody")
		}
		limit, err := fs.ReadFile(filepath.Join(m.Cgroup, "memory.max"))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		bytes, err := strconv.ParseInt(strings.TrimSpace(string(limit)), 10, 64)
		if err != nil || bytes <= 0 {
			return errors.New("invalid saved member memory cap")
		}
		err = (&memoryAttempt{fs: fs, path: m.Cgroup, bytes: bytes}).localLimitFailure()
		if err == nil {
			continue
		}
		if ceilingDiagnostic(err.Error(), "") == "" {
			return err
		}
		cause := err.Error()
		if i < len(record.Members) {
			cause = "native member " + m.Name + ": " + cause
		}
		r := classifyAttemptOutcome(Result{Machine: machine, Session: s.state.Session, Execution: Execution{ID: s.state.Job.ID, Attempt: s.state.Job.Attempt}, ReleasePending: true, Error: cause, ExecutionCause: &RuntimeCause{Operation: "command", Class: "resource_limit"}}, attemptCause{OutOfMemory: true})
		if err := saveWorkerJSON(s.dir, s.state.Identity+".result.json", r); err != nil {
			return err
		}
		s.state.Result = &r
		return nil
	}
	return nil
}

// Cancellation keeps helpers available while main drains. Only after main's
// exit do surviving helpers receive TERM and their own full accelerator grace.
func (g *nativeGroup) drainCancelledSidecars() error {
	g.p.stop(g.worker.Clock.Now(), acceleratorStopGrace(g.worker.AcceleratorStopGrace), false)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		g.p.mu.Lock()
		mainDone := g.main == nil || g.main.Exit != nil
		g.p.mu.Unlock()
		if mainDone {
			break
		}
		g.p.enforceGrace(g.worker.Clock.Now())
		<-tick.C
	}
	g.p.mu.Lock()
	if g.custody.SidecarStopAt == nil {
		deadline := g.worker.Clock.Now().Add(acceleratorStopGrace(g.worker.AcceleratorStopGrace))
		g.custody.SidecarStopAt = &deadline
	}
	deadline := *g.custody.SidecarStopAt
	err := g.saveLocked()
	if err == nil {
		g.signalLocked(nil, syscall.SIGTERM)
	}
	g.p.mu.Unlock()
	if err != nil {
		return err
	}
	if err := g.memory.termOutsideGroups(map[int]bool{g.supervisor.Process.Pid: true}); err != nil {
		return err
	}
	for {
		members, err := workerGroupMembers(g.supervisor.Process.Pid)
		populated, populationErr := g.memory.outsideGroups(map[int]bool{g.supervisor.Process.Pid: true}, false)
		if err != nil || populationErr != nil {
			return errors.Join(err, populationErr)
		}
		if !populated && (len(members) == 0 || len(members) == 1 && members[0] == g.supervisor.Process.Pid) {
			return nil
		}
		if !g.worker.Clock.Now().Before(deadline) {
			g.p.mu.Lock()
			g.signalLocked(nil, syscall.SIGKILL)
			g.p.killed = true
			g.p.mu.Unlock()
			return nil // The existing subtree cleanup must still prove whole-group exit.
		}
		<-tick.C
	}
}

// Recovery resumes cancellation's two phases without renewing a saved helper
// deadline. Authenticate main's birth and cgroup before touching it; ordinary
// whole-group recovery authenticates the remaining custody before helper TERM.
func (s *workerStore) drainCancelledNativeMain(st *workerState, clock Clock, memoryFiles ...memoryFS) error {
	data, err := os.ReadFile(filepath.Join(s.dir, "native-"+st.Identity+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var record struct {
		Identity string
		Members  []nativeMember
	}
	if err := json.Unmarshal(data, &record); err != nil {
		return err
	}
	if record.Identity != st.Identity {
		return errors.New("mismatched native cancellation custody")
	}
	// A per-command memory cap also uses native custody, without sidecars.
	// It does not authorize a second cancellation phase.
	if !slices.ContainsFunc(record.Members, func(m nativeMember) bool { return m.Name != "main" && m.PID > 0 }) {
		return nil
	}
	persist := func() error { return saveWorkerJSON(s.dir, "attempt-"+st.Identity+".json", st) }
	if st.SidecarStopAt == nil {
		if st.StopAt == nil {
			deadline := clock.Now().Add(acceleratorStopGrace(st.StopGrace))
			st.StopAt = &deadline
			if err := persist(); err != nil {
				return err
			}
		}
		for _, main := range record.Members {
			if main.Name != "main" || main.PID <= 0 {
				continue
			}
			var memory *memoryAttempt
			if main.Cgroup != "" {
				if st.Cgroup == "" || main.Cgroup != filepath.Join(st.Cgroup, "main") {
					return errors.New("mismatched native main cgroup custody")
				}
				if _, err := os.Stat(main.Cgroup); err == nil {
					var fs memoryFS = osMemoryFS{}
					if len(memoryFiles) > 0 {
						fs = memoryFiles[0]
					}
					memory = &memoryAttempt{fs: fs, path: main.Cgroup}
				} else if !errors.Is(err, os.ErrNotExist) {
					return err
				}
			}
			alive := func() (bool, error) {
				birth, err := processBirth(main.PID)
				if errors.Is(err, os.ErrNotExist) {
					return false, nil
				}
				if err != nil {
					return false, err
				}
				if birth != main.Birth || main.Birth == "" {
					return false, nil
				}
				out, err := processPS("-p", strconv.Itoa(main.PID), "-o", "stat=")
				var exited *exec.ExitError
				if errors.As(err, &exited) && exited.ExitCode() == 1 {
					return false, nil
				}
				if err != nil {
					return false, err
				}
				return strings.TrimSpace(string(out)) != "" && !strings.HasPrefix(strings.TrimSpace(string(out)), "Z"), nil
			}
			signal := func(sig syscall.Signal) error {
				live, err := alive()
				if err != nil {
					return err
				}
				if live {
					if err := syscall.Kill(main.PID, sig); err != nil && !errors.Is(err, syscall.ESRCH) {
						return err
					}
				}
				return nil
			}
			if err := signal(syscall.SIGTERM); err != nil {
				return err
			}
			if err := memory.termOutsideGroups(map[int]bool{}); err != nil {
				return err
			}
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for {
				live, err := alive()
				populated, populationErr := memory.populated()
				if err != nil || populationErr != nil {
					return errors.Join(err, populationErr)
				}
				if !live && !populated {
					break
				}
				if !clock.Now().Before(*st.StopAt) {
					if err := signal(syscall.SIGKILL); err != nil {
						return err
					}
					if err := memory.stop(clock); err != nil {
						return err
					}
				}
				<-tick.C
			}
		}
		deadline := clock.Now().Add(acceleratorStopGrace(st.StopGrace))
		st.SidecarStopAt = &deadline
		if err := persist(); err != nil {
			return err
		}
	}
	st.StopAt = st.SidecarStopAt
	return persist()
}

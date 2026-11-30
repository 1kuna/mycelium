package myce

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"mycelium/internal/planner"
)

func identityHash(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func extensionEnvironmentIdentity(e Extension, m *Machine) string {
	keys := map[string]string{}
	if v := e.variant(machineTarget(m)); v != nil {
		for n, r := range v.Environments {
			keys[n] = r.Key
		}
	}
	return identityHash(keys)
}
func extensionCheckIdentity(e Extension, m *Machine) string {
	view, ok := e.forMachine(m)
	if !ok {
		return ""
	}
	return identityHash(struct {
		Digest    string
		Target    ExecutionTarget
		Check     []string
		Baselines map[string]ExtensionBaseline
	}{e.Digest, machineTarget(m), view.Check, view.Baselines})
}
func extensionPreparationKey(e Extension, m *Machine) string {
	return identityHash(struct {
		Digest      string
		Target      ExecutionTarget
		Fingerprint string
	}{e.Digest, machineTarget(m), m.ExtensionFingerprint})
}
func (q *Queue) extensionPreparationPlan(m *Machine) []EnvironmentRecipe {
	if !q.hostLaunchAllowed(m, m.Session) {
		return nil
	}
	var builds []planner.Job
	extensions := make(map[string]*Extension)
	for _, j := range q.liveJobs() {
		if j.State != "queued" || !j.Spec.extensionJob() || !q.structuralDemandPolicy(j, m) || !q.reservationAllows(j, m) || !callerDeviceAllowed(j, m) || q.diskHeadroomReason(j, m) != "" {
			continue
		}
		for i := range j.Extensions {
			e := &j.Extensions[i]
			if !slices.Contains(e.platforms(), m.GPU) || e.targetUnavailableReason(machineTarget(m)) != "" {
				continue
			}
			prepared := false
			for _, r := range m.ExtensionReports {
				if r.Digest == e.Digest && r.Setup && (len(e.Variants) == 0 && !strings.HasPrefix(r.CheckID, "auto-") || matchingExtensionReport(*e, m, r)) {
					prepared = true
				}
			}
			if prepared {
				if v := e.variant(machineTarget(m)); v != nil {
					for _, r := range v.Environments {
						if !slices.Contains(m.Environments, r.Key) {
							prepared = false
						}
					}
				}
				if len(e.Assets) > 0 && !slices.Contains(m.Environments, extensionPreparationKey(*e, m)) {
					prepared = false
				}
				if prepared {
					continue
				}
			}
			key := extensionPreparationKey(*e, m)
			failed := false
			for _, r := range m.EnvironmentReports {
				if r.Key == key && environmentReportMatches(r, m) && q.environmentReportBlocked(r) {
					failed = true
				}
			}
			if failed {
				continue
			} // negative cache: new content/fingerprint permits another attempt
			extensions[j.ID] = e
			builds = append(builds, q.plannerOrder(j))
			break
		}
	}
	demand := planner.Place(planner.Snapshot{Demands: builds}, q.clock).Turn
	if demand == "" {
		return nil
	}
	return q.extensionPreparationOffer(*extensions[demand], m, q.s.Jobs[demand])
}

func (q *Queue) extensionPreparationOffer(e Extension, m *Machine, demand *Job) []EnvironmentRecipe {
	key := extensionPreparationKey(e, m)
	for _, r := range m.EnvironmentReports {
		if r.Key == key && environmentReportMatches(r, m) && q.environmentReportBlocked(r) {
			return nil
		}
	}
	launch := q.issuePreparationFor(m, "environment", key, demand)
	return []EnvironmentRecipe{{Key: key, Platform: m.GPU, Preparation: &ExtensionSelection{Name: e.Name, Version: e.Version, Digest: e.Digest}, Launch: &launch}}
}

// Assigning an accelerator job first closes this worker's preparation window.
// On an idle check-in, let an eligible setup demand with scheduling precedence
// use that window before assigning a later accelerator job.
func (q *Queue) offerExtensionPreparationBeforeAssignment(m, target *Machine, next *Job, reply *Reply) bool {
	if next.Spec.Needs.cpuOnly() || !q.environmentPreparationAvailable(target) {
		return false
	}
	plan := q.checkinEnvironmentPlan(m)
	if len(plan) == 0 || plan[0].Preparation == nil || plan[0].Platform == "cpu" {
		return false
	}
	l := plan[0].Launch
	demand := q.s.Jobs[l.Demand]
	preparationTarget := allocationMachine(m, []string{l.Device})
	if demand == nil || demand.State != "queued" || demand.Pause != nil ||
		!jobTargetMatches(demand, preparationTarget) || q.deviceAdmissionBlocked(preparationTarget) ||
		q.productionAdmissionHold(demand, preparationTarget) != nil {
		return false
	}
	order := planner.Snapshot{Demands: []planner.Job{q.plannerOrder(demand), q.plannerOrder(next)}}
	if planner.Place(order, q.clock).Turn != demand.ID || demand.ID == next.ID {
		return false
	}
	reply.EnvironmentPlan = plan
	return true
}

// Registry bytes are fetched by their frozen digest, then reparsed and verified.
// All subprocesses and downloads share the existing preparation launch fence.
func (w Worker) prepareRegisteredExtension(ctx context.Context, plan EnvironmentRecipe) (err error) {
	if plan.Platform == "cpu" {
		w, err = w.forAttempt(Job{Spec: Spec{Needs: ResourceNeeds{Platform: Platform{Required: []string{"cpu"}}}}})
		if err != nil {
			return err
		}
	}
	if plan.Launch != nil && plan.Launch.Device != "" {
		w, err = w.forAttempt(Job{AllocatedDevices: []string{plan.Launch.Device}})
		if err != nil {
			return err
		}
	}
	if plan.Preparation == nil {
		return errors.New("missing extension preparation identity")
	}
	if err = checkLaunchGate(ctx); err != nil {
		return err
	}
	var e Extension
	if err = w.Client.Call(ctx, "GET", "/api/extensions/"+plan.Preparation.Digest, nil, &e); err != nil {
		return err
	}
	e, err = extensionFromFiles(e.Files)
	if err != nil {
		return err
	}
	if e.Digest != plan.Preparation.Digest || e.Name != plan.Preparation.Name || e.Version != plan.Preparation.Version || extensionPreparationKey(e, &w.Machine) != plan.Key {
		return errors.New("registry digest or preparation identity mismatch")
	}
	if err = w.environmentCache.init(); err != nil {
		return err
	}
	flight, err := w.environmentCache.lock(ctx, "extension-"+e.Digest, syscall.LOCK_EX)
	if err != nil {
		return err
	}
	defer unlockEnvironment(flight)
	if err = InstallExtension(w.ExtensionRoot, e); err != nil {
		return err
	}
	touchExtensionUse(w.ExtensionRoot, e, workerNow(w.Clock))
	// A delayed/repeated offer is not a new environment identity. Retain the
	// exact check only while every prepared prefix is still ready and use-locked.
	{
		checked := true
		old := readExtensionReports(w.ExtensionRoot, e, w.Machine.GPU)
		for _, work := range extensionWorks(e) {
			found := false
			for _, r := range old {
				if r.Work == work && r.Setup && matchingExtensionReport(e, &w.Machine, r) {
					found = true
				}
			}
			checked = checked && found
		}
		if checked {
			recipes := []EnvironmentRecipe{}
			if v := e.variant(machineTarget(&w.Machine)); v != nil {
				for _, recipe := range v.Environments {
					recipes = append(recipes, recipe)
				}
			}
			view, _ := e.forMachine(&w.Machine)
			if len(view.Setup) > 0 || len(e.Assets) > 0 {
				recipes = append(recipes, EnvironmentRecipe{Key: plan.Key})
			}
			for _, recipe := range recipes {
				recipe.readyOnly = true
				_, release, readyErr := w.environmentCache.Acquire(ctx, recipe)
				if errors.Is(readyErr, errExtensionUnavailable) {
					checked = false
					break
				}
				if readyErr != nil {
					return readyErr
				}
				defer release()
			}
			if checked {
				return nil
			}
		}
	}
	reports := []ExtensionReport{}
	for _, work := range extensionWorks(e) {
		reports = append(reports, newExtensionReport(e, &w.Machine, work))
	}
	defer func() {
		for i := range reports {
			reports[i].Setup = err == nil
			reports[i].Qualified = false
			reports[i].Reason = "check required"
			if err != nil {
				reports[i].Reason = "environment build failed: " + err.Error()
			}
		}
		err = errors.Join(err, writeExtensionReports(w.ExtensionRoot, e, w.Machine.GPU, reports))
	}()
	if err = writeExtensionReports(w.ExtensionRoot, e, w.Machine.GPU, reports); err != nil {
		return err
	}
	// Each environment retains a use lock until setup and asset staging complete.
	roots := map[string]string{}
	if v := e.variant(machineTarget(&w.Machine)); v != nil {
		names := make([]string, 0, len(v.Environments))
		for n := range v.Environments {
			names = append(names, n)
		}
		slices.Sort(names)
		for _, n := range names {
			r := v.Environments[n]
			var release func()
			roots[n], release, err = w.environmentCache.Acquire(ctx, r)
			if err != nil {
				return err
			}
			defer release()
		}
	}
	view, ok := e.forMachine(&w.Machine)
	if !ok {
		return errors.New("extension target unavailable")
	}
	// No synthetic environment for preparation that has nothing left to do.
	if len(view.Setup) == 0 && len(e.Assets) == 0 {
		return nil
	}
	root := filepath.Join(w.environmentCache.Root, plan.Key)
	env, err := extensionEnvironment(w.ExtensionRoot, e, w.Machine.GPU, w.Machine.Device)
	if err == nil {
		var controls map[string]string
		controls, err = w.deviceEnvironment()
		for k, v := range controls {
			env[k] = v
		}
	}
	if err != nil {
		return err
	}
	setup := view.Setup
	if v := e.variant(machineTarget(&w.Machine)); v != nil {
		main := v.Execution.Main.Environment
		if roots[main] != "" {
			bindEnvironment(env, roots[main])
		}
		for name, prefix := range roots {
			setup = expandArgs(setup, executionReplacer(env["MYCE_EXTENSION_DIR"], prefix, name, machineTarget(&w.Machine)))
		}
	}
	setup = expandArgs(setup, extensionAssetReplacer(e, root))
	setup = expandArgs(setup, strings.NewReplacer("{extension}", env["MYCE_EXTENSION_DIR"], "{cache}", env["MYCE_EXTENSION_CACHE"]))
	recipe := EnvironmentRecipe{Key: plan.Key, Assets: e.Assets}
	recipe.prepare = func(ctx context.Context, root string, out io.Writer) error {
		if len(setup) == 0 {
			return nil
		}
		return runRecordedCommand(ctx, setup, env["MYCE_EXTENSION_DIR"], cleanExtensionEnv(env), out, commandScope{StateDir: root, Clock: w.Clock}, "build-state.json")
	}
	_, release, err := w.environmentCache.Acquire(ctx, recipe)
	if release != nil {
		defer release()
	}
	return err
}
func extensionAssetReplacer(e Extension, root string) *strings.Replacer {
	pairs := []string{}
	for name := range e.Assets {
		pairs = append(pairs, "{assets."+name+"}", filepath.Join(root, "assets", name))
	}
	return strings.NewReplacer(pairs...)
}
func newExtensionReport(e Extension, m *Machine, work string) ExtensionReport {
	r := ExtensionReport{Device: extensionReportDevice(m.GPU, m.Device), Name: e.Name, Version: e.Version, Digest: e.Digest, Platform: m.GPU, Work: work, Fingerprint: m.ExtensionFingerprint, Host: hostID(m), EnvironmentIdentity: extensionEnvironmentIdentity(e, m), CheckDigest: extensionCheckIdentity(e, m), Reason: "check required"}
	if len(e.Variants) > 0 {
		t := machineTarget(m)
		r.Target = &t
	}
	return r
}

// memoizeExtensionQualifications scopes qualification reuse to one scheduler or
// detached observation pass. Capacity projections inherit the memo; report and
// target identities remain part of the key. Live inventory is cleared before
// the caller releases q.mu, and observation copies omit this private field.
func (q *Queue) memoizeExtensionQualifications(targets []*Machine) func() {
	installed := []*Machine{}
	install := func(m *Machine) {
		if m != nil && m.qualificationMemo == nil {
			m.qualificationMemo = map[extensionQualificationKey]string{}
			installed = append(installed, m)
		}
	}
	for _, m := range q.s.Machines {
		install(m)
	}
	for _, m := range targets {
		install(m)
	}
	return func() {
		for _, m := range installed {
			m.qualificationMemo = nil
		}
	}
}

// extensionQualificationReason is the single qualification predicate for check
// verdicts, cached reports and placement. Empty means qualified for this host.
// A successful command alone is only smoke evidence, never qualification.
type extensionQualificationKey struct {
	digest                      string
	report                      ExtensionReport
	target, reportTarget        ExecutionTarget
	host, device, fingerprint   string
	reportHasTarget, hasDevices bool
}

func extensionQualificationReason(e Extension, r ExtensionReport, m *Machine) (reason string) {
	// Frozen extension bytes and inventory are immutable during a candidate
	// pass. Many jobs use the same check: evaluate its complete predicate once,
	// rather than repeatedly preparing identities and validating that report.
	if m.qualificationMemo != nil && len(e.Digest) == 64 {
		key := extensionQualificationKey{digest: e.Digest, report: r, target: machineTarget(m), host: hostID(m), device: m.Device, fingerprint: m.ExtensionFingerprint, hasDevices: m.Devices != nil, reportHasTarget: r.Target != nil}
		if r.Target != nil {
			key.reportTarget = *r.Target
		}
		key.report.Target = nil
		if cached, ok := m.qualificationMemo[key]; ok {
			return cached
		}
		defer func() { m.qualificationMemo[key] = reason }()
	}
	return uncachedExtensionQualificationReason(e, r, m)
}

func uncachedExtensionQualificationReason(e Extension, r ExtensionReport, m *Machine) string {
	view, ok := e.forMachine(m)
	if strings.HasPrefix(r.CheckID, "auto-") && !matchingExtensionReport(e, m, r) {
		return "host, environment or check identity changed; check required"
	}
	if m.Devices != nil && (extensionReportDevice(r.Platform, r.Device) != extensionReportDevice(m.GPU, m.Device) || r.Fingerprint == "" || r.Fingerprint != m.ExtensionFingerprint) {
		return "device identity changed; check required"
	}
	if !ok || !e.matchesTarget(m) || !slices.Contains(e.platforms(), m.GPU) {
		return "extension target does not match this host"
	}
	if len(view.Check) == 0 {
		return "declare a check command and a native baseline in baselines[" + r.Work + "]"
	}
	if _, ok := view.baseline(r.Work, m.GPU); !ok {
		return "declare a native baseline in baselines[" + r.Work + "] for the check command"
	}
	if r.Digest != e.Digest || r.Platform != m.GPU || !r.Qualified {
		return "successful check required for this extension version and platform"
	}
	if len(e.Variants) == 0 {
		return ""
	} // existing legacy checks retain their wire contract
	if r.Target == nil || *r.Target != machineTarget(m) || r.Host == "" || r.Host != hostID(m) || r.Fingerprint == "" || r.Fingerprint != m.ExtensionFingerprint || r.EnvironmentIdentity != extensionEnvironmentIdentity(e, m) || r.CheckDigest != extensionCheckIdentity(e, m) || r.CheckID == "" || !r.Setup {
		return "host, environment or check identity changed; check required"
	}
	return ""
}

func (q *Queue) extensionByDigest(digest string, requestContexts ...context.Context) (Extension, error) {
	requestCtx := requestContext(requestContexts)

	q.fileLifecycle.RLock()
	defer q.fileLifecycle.RUnlock()
	requestUnlock1 := requestReadLock(requestCtx, &q.mu)
	for _, e := range q.s.Extensions {
		if e.Digest == digest {
			store := q.files
			// Detach maps before hydrating outside the queue mutex.
			b, _ := json.Marshal(e)
			var out Extension
			_ = json.Unmarshal(b, &out)
			requestUnlock1()
			err := store.hydrateExtension(&out)
			return out, err
		}
	}
	requestUnlock1()
	return Extension{}, fmt.Errorf("extension digest is not registered")
}

// The legacy single fake GPU and canonical fake device 0 are the same fixture.
func extensionReportDevice(platform, device string) string {
	if platform == "cpu" {
		return ""
	}
	if platform == "fake" && device == "" {
		return "0"
	}
	return device
}

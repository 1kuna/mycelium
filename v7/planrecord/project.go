package planrecord

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// Projection lists every field that can contribute data, including map
// keys. New scalar fields, byte sequences and interfaces are omitted by default.
// Each policy applies only through containers; nested structs use their own
// rules. Identifiers in different structs use the same token when they join.
type stringsPolicy struct {
	key, inner, value stringRule
	scalar            bool
}

type stringRule func(projector, string) string

type projector struct {
	key string // random writer-local HMAC key, never recorded

	jobs     map[string]int
	rawJobs  bool
	machines map[string]int
	recipes  map[string]int
	projects map[string]int
	tokens   map[string]string
	slots    map[string]int
	variants map[string]string
	made     map[string]bool
}

func newProjector() projector { return projector{key: rand.Text()} }

func queueJobID(s string) bool {
	// The queue generates 16 lowercase hex digits.
	return len(s) == 16 && strings.IndexFunc(s, func(c rune) bool {
		return !strings.ContainsRune("0123456789abcdef", c)
	}) == -1
}

func jobID(p projector, s string) string {
	if _, ok := p.jobs[s]; ok && p.rawJobs {
		return s
	}
	return rankedID(p, s, "j", p.jobs)
}

func machineID(p projector, s string) string {
	return rankedID(p, s, "m", p.machines)
}

func projectID(p projector, s string) string {
	return rankedID(p, s, "p", p.projects)
}

func rankedID(p projector, s, prefix string, ranks map[string]int) string {
	token := opaque(p, s)
	if rank, ok := ranks[s]; ok {
		// Preserve name ordering in this frame. The keyed suffix is stable
		// over the lifetime of the writer even if the rank changes.
		return p.remember(fmt.Sprintf("%s%016x-%s", prefix, rank, token))
	}
	return token
}

func holdSelector(p projector, s string) string {
	name, class, scoped := strings.Cut(s, "/")
	if name != "*" {
		name = projectID(p, name)
	}
	if scoped {
		return p.remember(name + "/" + jobClass(p, class))
	}
	return name
}

func present(_ projector, s string) string {
	if s != "" {
		return "present"
	}
	return ""
}

func opaque(p projector, s string) string {
	if s == "" {
		return ""
	}
	if token, ok := p.tokens[s]; ok {
		return token
	}
	h := hmac.New(sha256.New, []byte(p.key))
	h.Write([]byte(s))
	token := hex.EncodeToString(h.Sum(nil))
	p.tokens[s] = token
	return p.remember(token)
}

func oneOf(allowed ...string) stringRule {
	for _, s := range allowed {
		fixedLabels[s] = true
	}
	return func(p projector, s string) string {
		if slices.Contains(allowed, s) {
			return s
		}
		return opaque(p, s)
	}
}

func identity(p projector, s string) string {
	for _, prefix := range []string{"files/", "trees/", "npm-v1-", "sha256:"} {
		if rest, ok := strings.CutPrefix(s, prefix); ok {
			return p.remember(prefix + opaque(p, rest))
		}
	}
	return opaque(p, s)
}

func recipeID(p projector, s string) string {
	token := identity(p, s)
	if rank, ok := p.recipes[s]; ok {
		// Equal-tier active builds yield in original key order. Retain
		// just the relative rank, followed by the stable keyed token.
		return p.remember(fmt.Sprintf("r%016x-%s", rank, token))
	}
	return token
}

func content(p projector, s string) string {
	if key, ok := strings.CutPrefix(s, "env/"); ok {
		return p.remember("env/" + recipeID(p, key))
	}
	return identity(p, s)
}

var (
	system   = oneOf("linux", "darwin", "windows", "freebsd", "openbsd", "netbsd", "dragonfly", "illumos", "solaris", "aix", "android", "ios")
	arch     = oneOf("amd64", "arm64", "386", "arm", "riscv64", "ppc64", "ppc64le", "s390x", "loong64", "mips", "mips64", "mipsle", "mips64le")
	platform = oneOf("cpu", "cuda", "xpu", "metal", "rocm", "fake", "vulkan", "mlx")
	formKind = oneOf(contract.FormAway, contract.FormFiles, contract.FormGPU, contract.FormGuest, contract.FormCUDAOnMetal)
)

func variantID(p projector, s string) string {
	if key, ok := p.variants[s]; ok {
		return key
	}
	return opaque(p, s)
}

func (p projector) recordVariant(v contract.Variant) {
	raw := contract.VariantKey(v)
	if _, exists := p.variants[raw]; exists {
		return
	}
	v.Target.OS = system(p, v.Target.OS)
	v.Target.Arch = arch(p, v.Target.Arch)
	v.Target.Platform = platform(p, v.Target.Platform)
	if v.Form != nil {
		f := *v.Form
		f.Kind, f.From = formKind(p, f.Kind), platform(p, f.From)
		v.Form = &f
	}
	p.variants[raw] = p.remember(contract.VariantKey(v))
}

func readyID(p projector, s string) string {
	for _, prefix := range []string{"qualified:", "check_failed:"} {
		if rest, ok := strings.CutPrefix(s, prefix); ok {
			parts := strings.Split(rest, "/")
			if len(parts) < 5 {
				return opaque(p, s)
			}
			v, ok := p.variants[strings.Join(parts[1:5], "/")]
			tail := parts[5:]
			if len(tail) > 0 {
				if form, exists := p.variants[strings.Join(parts[1:6], "/")]; exists {
					v, ok, tail = form, true, tail[1:]
				}
			}
			if !ok {
				return opaque(p, s)
			}
			result := prefix + identity(p, parts[0]) + "/" + v
			if len(tail) > 0 {
				slots := strings.Join(tail, "/")
				var ids []string
				if strings.HasPrefix(slots, "[") && json.Unmarshal([]byte(slots), &ids) == nil {
					for i, id := range ids {
						ids[i] = resource(p, id)
					}
					result += "/" + contract.CheckDeviceSet(ids)
				} else {
					result += "/" + resource(p, slots)
				}
			}
			return p.remember(result)
		}
	}
	return recipeID(p, s)
}

func resource(p projector, s string) string {
	if s == "" || fixedPoolName(s) {
		return s
	}
	return rankedID(p, s, "d", p.slots)
}

func fixedPoolName(s string) bool {
	return s == "cpu" || s == "ram" || s == "card"
}

func parity(p projector, s string) string {
	parts := strings.Split(s, "/")
	if len(parts) == 3 {
		rules := []stringRule{system, arch, platform}
		for i, part := range parts {
			if part != "*" {
				parts[i] = rules[i](p, part)
			}
		}
		return p.remember(strings.Join(parts, "/"))
	}
	parts = strings.Split(s, ",")
	for i, part := range parts {
		word := strings.TrimSpace(part)
		switch word {
		case "mac", "arm", "x86":
			parts[i] = word
		default:
			for _, rule := range []stringRule{system, arch, platform} {
				if rule(p, word) == word {
					parts[i] = word
					break
				}
				parts[i] = opaque(p, word)
			}
		}
	}
	return p.remember(strings.Join(parts, ","))
}

func reasonCode(p projector, s string) string {
	if _, ok := contract.ReasonOwner(s); ok {
		return s
	}
	return opaque(p, s)
}

var rules = map[reflect.Type]map[string]stringsPolicy{}

func allow[T any](fields string, value stringRule) {
	allowMap[T](fields, value, value)
}

func allowMap[T any](fields string, key, value stringRule) {
	t := reflect.TypeFor[T]()
	if rules[t] == nil {
		rules[t] = map[string]stringsPolicy{}
	}
	for _, name := range strings.Fields(fields) {
		if _, ok := t.FieldByName(name); !ok {
			panic("invalid plan recording field: " + t.Name() + "." + name)
		}
		policy := rules[t][name]
		policy.key, policy.value = key, value
		rules[t][name] = policy
	}
}

func init() {
	// Keep only known machine and job references. Project names are used
	// for joins and ordering, so give them frame-relative ranked tokens.
	allow[contract.Snapshot]("StoreHost", machineID)
	allow[contract.Snapshot]("Usage", projectID)
	allow[contract.Snapshot]("AdmitReplicas", jobID)
	allow[contract.Snapshot]("StoreVolume", resource)
	allow[contract.Snapshot]("BuildTiers", recipeID)
	allow[contract.AttemptRef]("Job", jobID)
	allow[contract.HostHold]("Only", holdSelector)
	allow[contract.MachineView]("ID", machineID)
	allow[contract.MachineView]("Session Version", opaque)
	allow[contract.MachineView]("Role", role)
	allow[contract.MachineView]("Off", present)
	allowMap[contract.MachineView]("DevicesOff", resource, present)
	allow[contract.MachineView]("Cached RecentInputs", content)
	allow[contract.MachineView]("Preparing SetUp Environments BuildStaging BuildMemory", recipeID)
	allow[contract.MachineView]("Refusals", identity)
	allow[contract.MachineView]("Ready", readyID)
	allow[contract.WorkerID]("Session Version", opaque)
	allow[contract.WorkerID]("Fingerprint", identity)
	allow[contract.Refusal]("Machine", machineID)
	allow[contract.Refusal]("Variant", variantID)
	allow[contract.Refusal]("Recipe", recipeID)
	allow[contract.Refusal]("Content", content)
	allow[contract.Refusal]("Kind", oneOf(contract.RefusedLaunch, contract.RefusedSetup, contract.RefusedPlatform, contract.RefusedCache, contract.RefusedOnce, contract.RefusedDisk, contract.RefusedRAM))
	allow[contract.Refusal]("Room Tried Need", resource)
	allow[contract.Refusal]("Reason", opaque) // repeated failures are grouped by the same diagnostic
	allow[contract.MachineKind]("OS", system)
	allow[contract.MachineKind]("Arch", arch)
	allow[contract.MachineKind]("Platforms", platform)
	allow[contract.MachineKind]("MemoryLayout", oneOf("discrete", "unified"))
	allow[contract.ExecutionTarget]("OS", system)
	allow[contract.ExecutionTarget]("Arch", arch)
	allow[contract.ExecutionTarget]("Platform", platform)
	allow[contract.Inventory]("Fingerprint", identity)
	allow[contract.Inventory]("Chassis", func(_ projector, s string) string {
		if s == "laptop" {
			return s
		}
		return ""
	})
	allow[contract.Inventory]("Tools ToolsAsked ToolVersions Features", opaque)
	allow[contract.Inventory]("Sandbox", sandbox)
	allow[contract.Inventory]("Role", role)
	allow[contract.Inventory]("StorageRole", oneOf(contract.StorageMachine, contract.NoRetainedData))
	allow[contract.Inventory]("Containment", oneOf("none", "cgroup-v2"))
	allow[contract.Inventory]("Forms", formKind)
	allow[contract.Inventory]("FormVersion", opaque)
	allow[contract.Inventory]("IsolatedEnvironmentBuilds", oneOf("ready", contract.IsolatedBuildProbePending, contract.IsolatedViewsPending))
	allow[contract.Inventory]("WheelImageViewFailure DarwinPlainJobFailure", present)
	allow[contract.ExecutionLane]("From", machineID)
	allow[contract.ExecutionLane]("RAMPool", resource)
	allow[contract.ExecutionLane]("Tools ToolsAsked ToolVersions Features", opaque)
	allow[contract.ExecutionLane]("Sandbox", sandbox)
	allow[contract.Device]("ID", resource)
	allow[contract.Device]("Platform", platform)
	allow[contract.Device]("Identity Fingerprint", identity)
	allow[contract.Device]("Fault", present)
	allow[contract.DarwinJobRetirement]("Fault", present)
	allow[contract.DarwinRepair]("Operation", present)
	allow[contract.DeviceSense]("ID", resource)
	allow[contract.InputFetch]("Job Failed", jobID)
	allow[contract.InputFetch]("Failure", present)
	allowMap[contract.InputFetch]("Refused", jobID, present)
	allow[contract.Pool]("Name", resource)
	allow[contract.DiskVolume]("ID", resource)
	allow[contract.PendingWrite]("Content", content)
	allow[contract.AttemptReading]("ContainerUse Footprint HighWater Growth", resource)
	allow[contract.Fill]("Verdict", oneOf(contract.FillHold, contract.FillLess, contract.FillMore))
	allow[contract.Fill]("Limit Room", resource)
	allow[contract.RunningAttempt]("Machine StopTo", machineID)
	allow[contract.RunningAttempt]("StopFor LetInBy", jobID)
	allow[contract.RunningAttempt]("Class", jobClass)
	allow[contract.RunningAttempt]("Devices Expected Known Stated", resource)
	allow[contract.RunningAttempt]("CanMove", oneOf(contract.MoveProgram, contract.MoveSaves))
	allow[contract.UnsizedRun]("Work", identity)
	allow[contract.BuildCleanupHold]("Owner", oneOf(string(contract.OwnerOperator), string(contract.OwnerMycelium), string(contract.OwnerYou)))
	allow[contract.EnvironmentPreparation]("Machine", machineID)
	allow[contract.EnvironmentPreparation]("State", oneOf(string(contract.EnvironmentBuilding), string(contract.EnvironmentReady), string(contract.EnvironmentPending), "failed", "retrying"))
	allow[contract.EnvironmentPreparation]("Detail", present)
	allow[contract.Cause]("Class", oneOf("host", "job", "planned", "cancelled"))
	allow[contract.Cause]("Code", oneOf(contract.CauseEnvironmentBuildFailed, contract.CauseBuildCleanup))
	allow[contract.Cause]("DetailCode", oneOf(contract.BuildDiagnosticSetup, contract.BuildDiagnosticInstaller, contract.BuildDiagnosticPlatform, contract.BuildDiagnosticUnsolvable))
	allow[contract.Cause]("Reason", present)
	allow[contract.PlacementTime]("Machine", machineID)
	allow[contract.PlacementTime]("Device", resource)
	allow[contract.PlacementTime]("Inventory Fingerprint", identity)
	allow[contract.EnvironmentRecipe]("Key ImageKey", recipeID)
	allow[contract.EnvironmentRecipe]("Platform", platform)
	allow[contract.EnvironmentRecipe]("Backend", oneOf("uv", "pixi", "npm"))
	allow[contract.Form]("Kind", formKind)
	allow[contract.Form]("From", platform)
	allow[contract.Variant]("Extension", identity)
	allow[contract.Variant]("Tools", opaque)
	allow[contract.Variant]("Isolation", oneOf("sandboxed", "ci", "unsandboxed"))
	allow[contract.RouteKey]("Machine", machineID)
	allow[contract.FailedTrial]("Fingerprint Revision", identity)
	allow[contract.FailedTrial]("Job", jobID)
	allow[contract.Comparison]("Fingerprint", identity)
	allow[contract.Comparison]("Trial", jobID)
	allow[contract.Comparison]("Devices", resource)
	allow[contract.Estimate]("HostSource CardSource", memorySource)
	allow[contract.Estimate]("Refused", present)
	allow[contract.Reason]("Machine", machineID)
	allow[contract.Reason]("Code", reasonCode)
	allow[contract.Reason]("Owner", oneOf(string(contract.OwnerYou), string(contract.OwnerOperator), string(contract.OwnerMycelium)))
	allow[contract.SetupDisk]("Restore ArchiveBytes Cache", content)
	allow[contract.JobCopy]("Missing Standby", machineID)
	allow[contract.JobView]("ID", jobID)
	allow[contract.JobView]("Project", projectID)
	allow[contract.JobView]("Allowed Excluded PinHost CarryTo", machineID)
	allow[contract.JobView]("Upstream YieldTo Group", jobID)
	allow[contract.JobView]("Class", jobClass)
	allow[contract.JobView]("Priority", oneOf("low", "normal", "high", "urgent"))
	allow[contract.JobView]("State", oneOf(
		string(contract.StateQueued), string(contract.StateRunning), string(contract.StateStopping), string(contract.StatePaused),
		string(contract.StateSucceeded), string(contract.StateFailed), string(contract.StateCancelled)))
	allow[contract.JobView]("Work MemoryWork Program CheckoutMemory CheckIdentity", identity)
	allow[contract.JobView]("Entry Needs", opaque)
	allow[contract.JobView]("Extension TranslationBlocker NoGuest", present)
	allow[contract.JobView]("PinDevice", resource)
	allow[contract.JobView]("Inputs ModelInputs", content)
	allow[contract.JobView]("ParityKinds", parity)
	allow[contract.JobView]("FormSaves", variantID)
	allowMap[contract.JobView]("Closed", machineID, opaque)
	allow[contract.ExtensionDeviceHold]("Machine", machineID)
	allow[contract.ExtensionDeviceHold]("Digest Identity", identity)
	allowMap[contract.Policy]("Allow StoredOn", projectID, machineID)
	allow[contract.Policy]("QueueNever", machineID)
	allowMap[contract.Policy]("MachineClasses", machineID, jobClass)
	rules[reflect.TypeFor[contract.Policy]()]["ClassAllow"] = stringsPolicy{
		key: projectID, inner: jobClass, value: machineID,
	}
	allow[contract.ReplicaLocation]("Machine", machineID)
	allow[contract.ReplicaLocation]("Parent", jobID)
	allow[contract.ReplicaLocation]("Device", resource)
	allow[contract.Opening]("Machine", machineID)
	allow[contract.Opening]("Devices Expected", resource)
	allow[contract.Opening]("CardSource", memorySource)
	allow[contract.Sized]("Need", resource)
	allow[contract.Start]("Machine", machineID)
	allow[contract.Start]("Job LetInBy AfterOpenings", jobID)
	allow[contract.Start]("AfterPrewarm", recipeID)
	allow[contract.Start]("Devices Expected WholePeaks", resource)
	allowMap[contract.Start]("MemorySources", resource, memorySource)
	allow[contract.Stop]("To", machineID)
	allow[contract.Stop]("For", jobID)
	allow[contract.Stop]("Cause", oneOf("preempt", "rank", "scarce_yield", "memory", "owner", "leave", "maintenance", "upgrade", "cancel", "split", "resident_retire", "sidecar_failed", "pause", "form", "move"))
	allow[contract.Fence]("Machine", machineID)
	allow[contract.Fence]("Head", jobID)
	allow[contract.Fence]("Pool", resource)
	allow[contract.IdleSlot]("Machine", machineID)
	allow[contract.IdleSlot]("Job", jobID)
	allow[contract.IdleSlot]("Slot", resource)
	allow[contract.IdleSlot]("Code", idleCode)
	allow[contract.DeviceObstacle]("Job", jobID)
	allow[contract.DeviceObstacle]("Kind", oneOf(contract.DeviceBackend, contract.DeviceShortage, contract.DeviceDependency, contract.DeviceProtected, contract.DeviceDefect, contract.DeviceConstraint))
	allow[contract.DeviceObstacle]("Code", idleCode)
	allow[contract.DeviceFit]("Machine", machineID)
	allow[contract.DeviceFit]("Job", jobID)
	allow[contract.DeviceFit]("Slot", resource)
	allow[contract.CapacityAction]("Machine", machineID)
	allow[contract.CapacityAction]("Project", projectID)
	allow[contract.CapacityAction]("Job", jobID)
	allow[contract.CapacityAction]("Slots", resource)
	allow[contract.CapacityAction]("Cause", idleCode)
	allow[contract.LostBuilder]("Machine", machineID)
	allow[contract.LostBuilder]("Key", recipeID)
	allow[contract.FormBuild]("Job", jobID)
	allow[contract.FormBuild]("Work Program", identity)
	allow[contract.FormBuild]("Variant", variantID)
	allow[contract.Build]("Jobs Lead", jobID)
	allow[contract.Build]("Replaces", recipeID)
	allow[contract.Plan]("DiskNeed Builds", machineID)
	allow[contract.Plan]("ColdJob Openings Reasons Ranked PublicModelsOnly PrewarmTargets Environments", jobID)
	allowMap[contract.Plan]("BuildStops", machineID, jobID)
	policy := rules[reflect.TypeFor[contract.Plan]()]["BuildStops"]
	policy.inner = recipeID
	rules[reflect.TypeFor[contract.Plan]()]["BuildStops"] = policy
	allowMap[contract.Plan]("ProductionReservations Prefetch Paused", machineID, jobID)
	allowMap[contract.Plan]("Standby", jobID, machineID)
	allowMap[contract.Plan]("VolumeNeed ProductionNeed", machineID, resource)
	allowMap[contract.Plan]("Yields", machineID, recipeID)
	allow[contract.Plan]("Tools", opaque)
}

var (
	role         = oneOf("node", "services", "interactive")
	sandbox      = oneOf("bwrap", "landlock", "seatbelt", contract.SandboxGuest, contract.SandboxMoves)
	jobClass     = oneOf(contract.JobClasses()...)
	memorySource = oneOf("declared", "learned", "sibling", "doubled", "platform_median", "capacity", "whole_device", "minimum", "hard_limit", "ram_probe", "guess")
	idleCode     = func(p projector, s string) string {
		switch s {
		case contract.IdleSeemedToFit, contract.IdleCores, contract.IdleDevice, contract.IdleRequirement, contract.IdleOtherGPU,
			contract.CapacityDisk, contract.CapacityMemory, contract.CapacityPin, contract.CapacityVariant:
			return s
		}
		return reasonCode(p, s)
	}
)

func (p projector) frame(frame Frame) (Frame, string) {
	p.tokens = map[string]string{}
	p.made = map[string]bool{}
	p.variants = map[string]string{}
	ids, projects := map[string]bool{}, map[string]bool{}
	p.rawJobs = true
	for _, job := range frame.Input.Jobs {
		if job.ID != "" {
			ids[job.ID] = true
			p.rawJobs = p.rawJobs && queueJobID(job.ID)
		}
		if job.Project != "" {
			projects[job.Project] = true
		}
	}
	p.jobs = make(map[string]int, len(ids))
	for i, id := range slices.Sorted(maps.Keys(ids)) {
		p.jobs[id] = i
	}
	p.projects = make(map[string]int, len(projects))
	for i, project := range slices.Sorted(maps.Keys(projects)) {
		p.projects[project] = i
	}
	machines := map[string]bool{}
	p.machines = make(map[string]int, len(frame.Input.Machines))
	allRecipes := map[string]bool{}
	slots := map[string]bool{}
	for _, machine := range frame.Input.Machines {
		if machine.ID != "" {
			machines[machine.ID] = true
		}
		for _, d := range machine.Inventory.Devices {
			if fixedPoolName(d.ID) {
				return Frame{}, "Device.ID"
			}
			if d.ID != "" {
				slots[d.ID] = true
			}
		}
		for _, volume := range machine.Sample.Disk {
			if fixedPoolName(volume.ID) {
				return Frame{}, "DiskVolume.ID"
			}
		}
		for _, key := range machine.ActiveBuilds() {
			allRecipes[key] = true
		}
	}
	for i, machine := range slices.Sorted(maps.Keys(machines)) {
		p.machines[machine] = i
	}
	// Card order is part of allocation order, even with custom worker labels.
	p.slots = make(map[string]int, len(slots))
	for i, slot := range slices.Sorted(maps.Keys(slots)) {
		p.slots[slot] = i
	}
	for _, j := range frame.Input.Jobs {
		for _, v := range j.Variants {
			p.recordVariant(v)
			if v.Target.OS != "" && v.Target.Arch != "" {
				continue
			}
			for _, m := range frame.Input.Machines {
				on := v
				on.Target = v.Target.On(m.Inventory.KindFor(v.Target))
				p.recordVariant(on)
			}
		}
	}
	p.recipes = make(map[string]int, len(allRecipes))
	for i, key := range slices.Sorted(maps.Keys(allRecipes)) {
		p.recipes[key] = i
	}
	var safe Frame
	p.project(reflect.ValueOf(&safe).Elem(), reflect.ValueOf(frame), stringsPolicy{})
	field, bad := p.unapproved(reflect.ValueOf(safe))
	if bad && field == "" {
		field = "Frame"
	}
	return safe, field
}

func (p projector) project(dst, src reflect.Value, policy stringsPolicy) {
	if src.Type() == reflect.TypeFor[time.Time]() {
		if policy.scalar {
			dst.Set(reflect.ValueOf(src.Interface().(time.Time).UTC()))
		}
		return
	}
	if src.Type() == reflect.TypeFor[contract.EnvironmentRecipe]() {
		r := src.Interface().(contract.EnvironmentRecipe)
		// The planner uses the lock format and whether there is a build.
		// Encode those facts without the lock's name or build arguments.
		s := dst.Addr().Interface().(*contract.EnvironmentRecipe)
		switch {
		case r.LockedWheels():
			s.LockFile = "wheel"
		case r.LockFile != "":
			s.LockFile = "other"
		}
		if len(r.Build) > 0 {
			s.Build = []string{""}
		}
	}
	switch src.Kind() {
	case reflect.String:
		if policy.value != nil {
			dst.SetString(policy.value(p, src.String()))
		}
	case reflect.Struct:
		allowed := rules[src.Type()]
		for i := range src.NumField() {
			if field := dst.Field(i); field.CanSet() {
				p.project(field, src.Field(i), allowed[src.Type().Field(i).Name])
			}
		}
	case reflect.Pointer:
		if !src.IsNil() && (policy.scalar || !numeric(src.Type().Elem())) {
			dst.Set(reflect.New(src.Type().Elem()))
			p.project(dst.Elem(), src.Elem(), policy)
		}
	case reflect.Slice, reflect.Array:
		if src.Type().Elem().Kind() == reflect.Uint8 || src.Type().Elem().Kind() == reflect.String && policy.value == nil || numeric(src.Type().Elem()) && !policy.scalar {
			return
		}
		if src.Kind() == reflect.Slice {
			if src.IsNil() {
				return
			}
			dst.Set(reflect.MakeSlice(src.Type(), src.Len(), src.Len()))
		}
		for i := range src.Len() {
			p.project(dst.Index(i), src.Index(i), policy)
		}
	case reflect.Map:
		if src.IsNil() || src.Type().Key().Kind() == reflect.String && policy.key == nil || numeric(src.Type().Elem()) && !policy.scalar {
			return
		}
		dst.Set(reflect.MakeMapWithSize(src.Type(), src.Len()))
		iter := src.MapRange()
		key := reflect.New(src.Type().Key()).Elem()
		value := reflect.New(src.Type().Elem()).Elem()
		for iter.Next() {
			key.SetZero()
			value.SetZero()
			// Each nested map uses the enclosing value policy for its keys.
			p.project(key, iter.Key(), stringsPolicy{value: policy.key, scalar: policy.scalar})
			inner := policy.inner
			if inner == nil {
				inner = policy.value
			}
			p.project(value, iter.Value(), stringsPolicy{key: inner, value: policy.value, scalar: policy.scalar})
			dst.SetMapIndex(key, value)
		}
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
		if policy.scalar {
			dst.Set(src)
		}
	}
}

func numeric(t reflect.Type) bool {
	kind := t.Kind()
	return t == reflect.TypeFor[time.Time]() || kind >= reflect.Bool && kind <= reflect.Float64
}

// filepath.Base is part of the planner's wheel-lock predicate. Supply its
// canonical value only in memory after decoding the recorded format.
func restoreLock(recipe *contract.EnvironmentRecipe) {
	if recipe != nil && recipe.LockFile == "wheel" {
		recipe.LockFile = "pylock.toml"
	}
}

func restoreLocks(f *Frame) {
	restoreJob := func(j contract.JobView) {
		for _, v := range j.Variants {
			restoreLock(v.Environment)
			for i := range v.SidecarEnvironments {
				restoreLock(&v.SidecarEnvironments[i])
			}
		}
	}
	for _, j := range f.Input.Jobs {
		restoreJob(j)
	}
	for _, builds := range f.Plan.Builds {
		for _, build := range builds {
			if build != nil {
				restoreLock(build.Recipe)
				if build.Stage != nil {
					restoreJob(*build.Stage)
				}
			}
		}
	}
}

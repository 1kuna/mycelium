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
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// projection lists every field that can contribute a string, including map
// keys. New strings, byte sequences and interfaces are omitted by default.
// Each policy applies only through containers; nested structs use their own
// rules. Identifiers in different structs use the same token when they join.
type stringsPolicy struct {
	key, value stringRule
}

type stringRule func(projector, string) string

type projector struct {
	key string // random writer-local HMAC key, never recorded

	jobs     map[string]bool
	machines map[string]bool
	recipes  map[string]int
}

func newProjector() projector { return projector{key: rand.Text()} }

func jobID(p projector, s string) string {
	if p.jobs[s] {
		return s
	}
	return opaque(p, s)
}

func machineID(p projector, s string) string {
	if p.machines[s] {
		return s
	}
	return opaque(p, s)
}

func keep(_ projector, s string) string { return s }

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
	h := hmac.New(sha256.New, []byte(p.key))
	h.Write([]byte(s))
	return hex.EncodeToString(h.Sum(nil))
}

func oneOf(allowed ...string) stringRule {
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
			return prefix + opaque(p, rest)
		}
	}
	return opaque(p, s)
}

func recipeID(p projector, s string) string {
	token := identity(p, s)
	if rank, ok := p.recipes[s]; ok {
		// Equal-tier active builds yield in original key order. Retain
		// just the relative rank, followed by the stable keyed token.
		return fmt.Sprintf("r%016x-%s", rank, token)
	}
	return token
}

func content(p projector, s string) string {
	if key, ok := strings.CutPrefix(s, "env/"); ok {
		return "env/" + recipeID(p, key)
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
	parts := strings.Split(s, "/")
	if len(parts) != 4 && len(parts) != 5 {
		return opaque(p, s)
	}
	n, err := strconv.Atoi(parts[3])
	if err != nil || strconv.Itoa(n) != parts[3] {
		return opaque(p, s)
	}
	parts[0], parts[1], parts[2] = system(p, parts[0]), arch(p, parts[1]), platform(p, parts[2])
	if len(parts) == 5 {
		kind, from, hasFrom := strings.Cut(parts[4], "-from-")
		parts[4] = formKind(p, kind)
		if hasFrom {
			parts[4] += "-from-" + platform(p, from)
		}
	}
	return strings.Join(parts, "/")
}

func readyID(p projector, s string) string {
	for _, prefix := range []string{"qualified:", "check_failed:"} {
		if rest, ok := strings.CutPrefix(s, prefix); ok {
			parts := strings.Split(rest, "/")
			if len(parts) < 5 {
				break
			}
			result := prefix + identity(p, parts[0]) + "/" + variantID(p, strings.Join(parts[1:5], "/"))
			tail := parts[5:]
			if len(tail) > 0 {
				kind, _, _ := strings.Cut(tail[0], "-from-")
				if formKind(p, kind) == kind && kind != "" {
					result = prefix + identity(p, parts[0]) + "/" + variantID(p, strings.Join(parts[1:6], "/"))
					tail = tail[1:]
				}
			}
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
			return result
		}
	}
	return recipeID(p, s)
}

func resource(p projector, s string) string {
	switch s {
	case "", "cpu", "ram", "card":
		return s
	}
	if kind, n, ok := strings.Cut(s, ":"); ok && kind != "" && platform(p, kind) == kind {
		if index, err := strconv.Atoi(n); err == nil && index >= 0 && strconv.Itoa(index) == n {
			return s
		}
	}
	return opaque(p, s)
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
		return strings.Join(parts, "/")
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
	return strings.Join(parts, ",")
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
		rules[t][name] = stringsPolicy{key, value}
	}
}

func init() {
	// Queue-assigned job and machine IDs and project names can be retained.
	allow[Frame]("Release", keep)
	allow[contract.Snapshot]("StoreHost Usage", keep)
	allow[contract.Snapshot]("AdmitReplicas", jobID)
	allow[contract.Snapshot]("StoreVolume", resource)
	allow[contract.Snapshot]("BuildTiers", recipeID)
	allow[contract.AttemptRef]("Job", jobID)
	allow[contract.HostHold]("Only", keep) // project/class exceptions
	allow[contract.MachineView]("ID", keep)
	allow[contract.MachineView]("Session Version", opaque)
	allow[contract.MachineView]("Role", role)
	allow[contract.MachineView]("Off", present)
	allowMap[contract.MachineView]("DevicesOff", resource, present)
	allow[contract.MachineView]("Cached RecentInputs", content)
	allow[contract.MachineView]("Preparing SetUp Environments BuildStaging", recipeID)
	allow[contract.MachineView]("Refusals", identity)
	allow[contract.MachineView]("Ready", readyID)
	allow[contract.WorkerID]("Session Version", opaque)
	allow[contract.WorkerID]("Fingerprint", identity)
	allow[contract.Refusal]("Machine", keep)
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
	allow[contract.Inventory]("WheelImageViewFailure", present)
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
	allow[contract.RunningAttempt]("Machine StopTo", keep)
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
	allow[contract.PlacementTime]("Machine", keep)
	allow[contract.PlacementTime]("Device", resource)
	allow[contract.PlacementTime]("Inventory Fingerprint", identity)
	allow[contract.EnvironmentRecipe]("Key ImageKey", recipeID)
	allow[contract.EnvironmentRecipe]("WheelProject", keep)
	allow[contract.EnvironmentRecipe]("Platform", platform)
	allow[contract.EnvironmentRecipe]("Backend", oneOf("uv", "pixi", "npm"))
	allow[contract.Form]("Kind", formKind)
	allow[contract.Form]("From", platform)
	allow[contract.Variant]("Extension", identity)
	allow[contract.Variant]("Tools", opaque)
	allow[contract.Variant]("Isolation", oneOf("sandboxed", "ci", "unsandboxed"))
	allow[contract.RouteKey]("Machine", keep)
	allow[contract.FailedTrial]("Fingerprint Revision", identity)
	allow[contract.FailedTrial]("Job", jobID)
	allow[contract.Comparison]("Fingerprint", identity)
	allow[contract.Comparison]("Trial", jobID)
	allow[contract.Comparison]("Devices", resource)
	allow[contract.Estimate]("HostSource CardSource", memorySource)
	allow[contract.Estimate]("Refused", present)
	allow[contract.Reason]("Machine", keep)
	allow[contract.Reason]("Code", reasonCode)
	allow[contract.Reason]("Owner", oneOf(string(contract.OwnerYou), string(contract.OwnerOperator), string(contract.OwnerMycelium)))
	allow[contract.SetupDisk]("Restore ArchiveBytes Cache", content)
	allow[contract.JobCopy]("Missing Standby", keep)
	allow[contract.JobView]("ID Project Allowed Excluded PinHost CarryTo", keep)
	allow[contract.JobView]("Upstream YieldTo Group", jobID)
	allow[contract.JobView]("Class", jobClass)
	allow[contract.JobView]("Priority", oneOf("low", "normal", "high", "urgent"))
	allow[contract.JobView]("State", oneOf("queued", "starting", "running", "succeeded", "failed", "cancelled", "paused", "stopping", "lost", "releasing", "needs_you"))
	allow[contract.JobView]("Work MemoryWork Program CheckoutMemory CheckIdentity", identity)
	allow[contract.JobView]("Entry Needs", opaque)
	allow[contract.JobView]("Extension TranslationBlocker NoGuest", present)
	allow[contract.JobView]("PinDevice", resource)
	allow[contract.JobView]("Inputs ModelInputs", content)
	allow[contract.JobView]("ParityKinds", parity)
	allow[contract.JobView]("FormSaves", variantID)
	allowMap[contract.JobView]("Closed", keep, opaque)
	allow[contract.ExtensionDeviceHold]("Machine", keep)
	allow[contract.ExtensionDeviceHold]("Digest Identity", identity)
	allow[contract.Policy]("Allow StoredOn QueueNever", keep)
	allowMap[contract.Policy]("MachineClasses", keep, jobClass)
	allow[contract.Policy]("ClassAllow", keep) // project -> class -> machine
	allow[contract.ReplicaLocation]("Machine", keep)
	allow[contract.ReplicaLocation]("Parent", jobID)
	allow[contract.ReplicaLocation]("Device", resource)
	allow[contract.Opening]("Machine", keep)
	allow[contract.Opening]("Devices Expected", resource)
	allow[contract.Opening]("CardSource", memorySource)
	allow[contract.Sized]("Need", resource)
	allow[contract.Start]("Machine", keep)
	allow[contract.Start]("Job LetInBy AfterOpenings", jobID)
	allow[contract.Start]("AfterPrewarm", recipeID)
	allow[contract.Start]("Devices Expected WholePeaks", resource)
	allowMap[contract.Start]("MemorySources", resource, memorySource)
	allow[contract.Stop]("To", keep)
	allow[contract.Stop]("For", jobID)
	allow[contract.Stop]("Cause", oneOf("preempt", "rank", "scarce_yield", "memory", "owner", "leave", "maintenance", "upgrade", "cancel", "split", "resident_retire", "sidecar_failed", "pause", "form", "move"))
	allow[contract.Fence]("Machine", keep)
	allow[contract.Fence]("Head", jobID)
	allow[contract.Fence]("Pool", resource)
	allow[contract.IdleSlot]("Machine", keep)
	allow[contract.IdleSlot]("Job", jobID)
	allow[contract.IdleSlot]("Slot", resource)
	allow[contract.IdleSlot]("Code", idleCode)
	allow[contract.DeviceObstacle]("Job", jobID)
	allow[contract.DeviceObstacle]("Kind", oneOf(contract.DeviceBackend, contract.DeviceShortage, contract.DeviceDependency, contract.DeviceProtected, contract.DeviceDefect, contract.DeviceConstraint))
	allow[contract.DeviceObstacle]("Code", idleCode)
	allow[contract.DeviceFit]("Machine", keep)
	allow[contract.DeviceFit]("Job", jobID)
	allow[contract.DeviceFit]("Slot", resource)
	allow[contract.CapacityAction]("Machine Project", keep)
	allow[contract.CapacityAction]("Job", jobID)
	allow[contract.CapacityAction]("Slots", resource)
	allow[contract.CapacityAction]("Cause", idleCode)
	allow[contract.LostBuilder]("Machine", keep)
	allow[contract.LostBuilder]("Key", recipeID)
	allow[contract.FormBuild]("Job", jobID)
	allow[contract.FormBuild]("Work Program", identity)
	allow[contract.FormBuild]("Variant", variantID)
	allow[contract.Build]("Jobs Lead", jobID)
	allow[contract.Build]("Replaces", recipeID)
	allow[contract.Plan]("DiskNeed Builds", keep)
	allow[contract.Plan]("ColdJob Openings Reasons Ranked PublicModelsOnly PrewarmTargets Environments", jobID)
	allowMap[contract.Plan]("ProductionReservations Prefetch Paused", keep, jobID)
	allowMap[contract.Plan]("Standby", jobID, keep)
	allowMap[contract.Plan]("VolumeNeed ProductionNeed", keep, resource)
	allowMap[contract.Plan]("Yields", keep, recipeID)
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

func (p projector) frame(frame Frame) Frame {
	p.jobs = make(map[string]bool, len(frame.Input.Jobs))
	for _, job := range frame.Input.Jobs {
		p.jobs[job.ID] = true
	}
	p.machines = make(map[string]bool, len(frame.Input.Machines))
	allRecipes := map[string]bool{}
	for _, machine := range frame.Input.Machines {
		p.machines[machine.ID] = true
		for _, key := range machine.ActiveBuilds() {
			allRecipes[key] = true
		}
	}
	p.recipes = make(map[string]int, len(allRecipes))
	for i, key := range slices.Sorted(maps.Keys(allRecipes)) {
		p.recipes[key] = i
	}
	var safe Frame
	p.project(reflect.ValueOf(&safe).Elem(), reflect.ValueOf(frame), stringsPolicy{})
	return safe
}

func (p projector) project(dst, src reflect.Value, policy stringsPolicy) {
	if src.Type() == reflect.TypeFor[time.Time]() {
		dst.Set(reflect.ValueOf(src.Interface().(time.Time).UTC()))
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
		if !src.IsNil() {
			dst.Set(reflect.New(src.Type().Elem()))
			p.project(dst.Elem(), src.Elem(), policy)
		}
	case reflect.Slice, reflect.Array:
		if src.Type().Elem().Kind() == reflect.Uint8 || src.Type().Elem().Kind() == reflect.String && policy.value == nil {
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
		if src.IsNil() || src.Type().Key().Kind() == reflect.String && policy.key == nil {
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
			p.project(key, iter.Key(), stringsPolicy{value: policy.key})
			p.project(value, iter.Value(), stringsPolicy{key: policy.value, value: policy.value})
			dst.SetMapIndex(key, value)
		}
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
		dst.Set(src)
	}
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

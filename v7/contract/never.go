package contract

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

// PlacementJob carries the submitted identity and policy into compatibility
// checks. The queue adds live state and the caller supplies the variant.
func (p Policy) PlacementJob(s Spec) JobView {
	_, inParts := s.Files[FirstSourcePart]
	j := JobView{Project: s.Project, Class: s.EffectiveClass(),
		Allowed: p.AllowedMachines(s), Excluded: s.ExcludedMachines, Closed: p.Closed(s.EffectiveClass()),
		ResidentStage: s.AuthoringOrigin == "pipeline_replica", SourceInParts: inParts,
		Ephemeral: s.WorkerData == WorkerDataEphemeral, Extension: s.Extension,
		Recheck: len(s.ExtensionCheck) != 0, CheckIdentity: s.CheckIdentity(), PlacementCost: s.PlacementCost}
	if s.RequirementReasons["host"] != "" && len(s.AllowedMachines) == 1 {
		j.PinHost = s.AllowedMachines[0]
	}
	if s.RequirementReasons["device"] != "" && s.Needs.GPU != nil && len(s.Needs.GPU.Devices) == 1 {
		j.PinDevice = s.Needs.GPU.Devices[0]
	}
	return j
}

// Never says why m can never run j as v, whatever else runs there and however
// long j waits: "" means it can. How much memory, disk or how many cards j
// needs is not its concern. pending names a tool the worker has not looked for
// yet. lasting leaves out what the machine's next report may change: its tools
// and its checks of extensions.
func (j *JobView) Never(v *Variant, m *MachineView, lasting bool) (why, pending string) {
	inv := &m.Inventory
	lane, ok := inv.Lane(v.Target)
	switch {
	case j.SourceInParts && !inv.SourceParts:
		return "its Mycelium is too old to unpack this project; update it there", ""
	case !inv.CanRunForm(*v):
		return "its worker cannot run this form (" + v.Form.Kind + ")", ""
	case !ok:
		want := slices.DeleteFunc([]string{v.Target.OS, v.Target.Arch, v.Target.Platform}, func(part string) bool { return part == "" })
		return inv.Kind.OS + "/" + inv.Kind.Arch + " can't run " + strings.Join(want, "/"), ""
	case v.PlatformConflict:
		return "needs.platform or its GPU requirement excludes " + v.Target.Platform, ""
	case lane.From != "" && j.Class == "production":
		// Approval for this kind of machine was earned on a real one.
		return "production needs its tools on the machine itself", ""
	case lane.From != "" && j.Ephemeral && v.HasEnvironment():
		// Even a read-only loan sends the recipe to the donor's cache.
		return "a guest cannot borrow a private environment", ""
	case lane.From != "" && j.NoGuest != "":
		return "a guest can't run it: " + j.NoGuest, ""
	case j.Frozen && v.Form != nil:
		return "it was put away while it ran as written", ""
	case j.Frozen && lane.CantWake(j.Needs) != "":
		return lane.CantWake(j.Needs), ""
	case v.Form != nil && v.Form.Check && j.Class == "production":
		return "production runs only the program its author wrote", ""
	case j.ResidentStage && (!inv.ResidentStages || lane.Kind.OS == "windows"):
		return "its worker does not support resident stages", ""
	case !v.AllowsNodeTarget(v.Target.On(lane.Kind)):
		return "its locked Pixi Node layer does not cover this system", ""
	case v.UsesWheelImages() && !inv.WheelImages && !inv.WheelImageProbePending:
		return "its worker has no verified wheel images", ""
	case v.ProjectNPM() && !lane.SupportsReadOnlyCache():
		return "it cannot protect a read-only npm cache", ""
	case !lane.Allows(*v):
		return "this guest runs plain commands only", ""
	case (v.Isolation == "sandboxed" || v.Isolation == "ci") && len(lane.Sandbox) == 0:
		return "no sandbox", ""
	case j.Closed[m.ID] != "": // also for a form that may leave a pin
		return j.Closed[m.ID], ""
	case slices.Contains(j.Excluded, m.ID):
		return "its author excluded it", ""
	case v.MinCPUCores > inv.LogicalCPUs:
		return fmt.Sprintf("it needs at least %d cores", v.MinCPUCores), ""
	case !v.LeavesPin() && j.PinHost != "" && j.PinHost != m.ID:
		return "its author pinned it to " + j.PinHost, ""
	case !v.LeavesPin() && j.Allowed != nil && !slices.Contains(j.Allowed, m.ID):
		return "it is not allowed on this machine", ""
	case !j.Resumes(v, lane.Kind):
		return "its checkpoint cannot resume on this system", ""
	}
	if j.PlacementCost.HostLimit() > 0 {
		row := j.PlacementCost.Rows[0]
		if len(j.Variants) != 1 || !v.Exclusive || v.Cards != 1 || j.PinDevice != row.Device || m.ID != row.Machine || inv.Fingerprint != row.Inventory ||
			!slices.ContainsFunc(inv.Devices, func(d Device) bool { return d.ID == row.Device && d.Fingerprint == row.Fingerprint }) {
			return "its measured machine or GPU changed", ""
		}
	}
	if lasting {
		return "", ""
	}
	for _, t := range v.Tools {
		if slices.Contains(lane.Tools, t) {
			continue
		}
		if slices.Contains(lane.ToolsAsked, t) {
			return "missing tool " + t, ""
		}
		pending = cmp.Or(pending, t)
	}
	if pending == "" {
		if why := inv.ToolBlocker(*v); why != "" {
			return why, ""
		}
	}
	if !j.Recheck && v.Extension != "" && slices.Contains(m.Ready, FailedKey(*v)) {
		return j.FailedCheck(v), ""
	}
	return "", pending
}

// FailedCheck says that v's extension failed its own check there.
func (j *JobView) FailedCheck(v *Variant) string {
	return "the qualification check of extension " + cmp.Or(j.Extension, v.Extension) + " failed on " + VariantKey(*v)
}

// LeavesPin reports a form made to run beside a pin or an allow-list, which
// otherwise hold, also for work that is deleted after it ran.
func (v *Variant) LeavesPin() bool { return v.Form != nil && v.Form.Private }

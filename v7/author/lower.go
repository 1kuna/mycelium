package author

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"mycelium/v7/contract"
)

// The grammar types carry r6.77's field order; these copy them onto the
// wire types field by field.

func (s spec) contract() contract.Spec {
	out := contract.Spec{
		Name: s.Name, Project: s.Project, Priority: s.Priority, JobPriority: s.JobPriority, Class: s.Class, SubmissionKey: s.SubmissionKey, Supersedes: s.Supersedes,
		Run: s.Run.contract(), Needs: s.Needs.contract(), Args: s.Args,
		Environment: contract.Environment{Backend: s.Environment.Backend, Name: s.Environment.Name, LockFile: s.Environment.LockFile,
			Python: s.Environment.Python, Platforms: s.Environment.Platforms, Files: s.Environment.Files},
		Targets: targets(s.Targets), Extension: s.Extension, ExtensionDigest: s.ExtensionDigest,
		Files: s.Files.contract(), Inputs: s.Inputs, Outputs: s.Outputs, Deadline: s.Deadline, Logs: s.Logs,
		Reference: s.Reference.contract(), VerifiedOnly: s.VerifiedOnly,
		Resumable: s.Resumable, CheckpointPolicy: s.CheckpointPolicy, Preemptible: s.Preemptible, WallTime: s.WallTime, CheckpointGrace: s.CheckpointGrace,
		GiveUpAt: s.GiveUpAt, StartBy: s.StartBy, StartWindow: s.StartWindow, ExpectedMinutes: s.ExpectedMinutes,
		Isolation: s.Isolation, Reason: s.Reason, RequirementReasons: s.RequirementReasons, RequireTarget: s.RequireTarget, OnlyPlatform: s.OnlyPlatform,
		AllowedMachines: s.AllowedMachines, ExcludedMachines: s.ExcludedMachines, SizeHint: contract.SizeHint(s.SizeHint),
		MemoryLimitGB: s.MemoryLimitGB, WorkerData: s.WorkerData, AllowCPUFallback: s.AllowCPUFallback, ExclusiveDevice: s.ExclusiveDevice,
		AuthoringOrigin: s.AuthoringOrigin, PrepareSource: s.PrepareSource, ProfileMemory: s.ProfileMemory,
	}
	if s.Execution != nil {
		e := s.Execution.contract()
		out.Execution = &e
	}
	for _, k := range s.KeepOnFailure {
		out.KeepOnFailure = append(out.KeepOnFailure, contract.KeepFile(k))
	}
	if s.Diagnostics != nil {
		out.Diagnostics = &contract.Diagnostics{}
		for _, r := range s.Diagnostics.Reports {
			out.Diagnostics.Reports = append(out.Diagnostics.Reports, contract.KeepFile(r))
		}
	}
	if s.Disk != nil {
		d := contract.DiskNeeds(*s.Disk)
		out.Disk = &d
	}
	if s.After != nil {
		a := contract.PieceDependency(*s.After)
		out.After = &a
	}
	if s.FanOut != nil {
		f := contract.FanOut{MaxConcurrency: s.FanOut.MaxConcurrency, ShareXPU: s.FanOut.ShareXPU}
		for _, p := range s.FanOut.Pieces {
			f.Pieces = append(f.Pieces, contract.FanOutPiece{Key: p.Key, Args: p.Args})
		}
		out.FanOut = &f
	}
	if s.Workload != nil {
		w := contract.Workload(*s.Workload)
		out.Workload = &w
	}
	if s.ResumeCompatibility != nil {
		r := contract.ResumeCompatibility{CheckpointFormat: s.ResumeCompatibility.CheckpointFormat, ResultContract: s.ResumeCompatibility.ResultContract}
		for _, t := range s.ResumeCompatibility.Targets {
			r.Targets = append(r.Targets, contract.ResumeTarget{Target: contract.ExecutionTarget(t.Target), Environment: t.Environment, ResultCheck: t.ResultCheck})
		}
		out.ResumeCompatibility = &r
	}
	if s.SharedInputs != nil {
		out.SharedInputs = map[string]contract.SharedInput{}
		for k, v := range s.SharedInputs {
			out.SharedInputs[k] = contract.SharedInput{NAS: v.NAS, Local: v.Local, SHA256: v.SHA256, SizeBytes: v.SizeBytes, Archive: v.Archive,
				UnpackedBytes: v.UnpackedBytes, ManifestFile: v.ManifestFile, Manifest: v.Manifest.contract()}
		}
	}
	if s.ModelSnapshots != nil {
		out.ModelSnapshots = map[string]contract.ModelSnapshot{}
		for k, v := range s.ModelSnapshots {
			out.ModelSnapshots[k] = contract.ModelSnapshot(v)
		}
	}
	return out
}

func (r runSpec) contract() contract.RunSpec {
	return contract.RunSpec{Command: r.Command, Workdir: r.Workdir, Env: r.Env, Sidecars: sidecars(r.Sidecars), MemoryGB: r.MemoryGB, PlatformTools: r.PlatformTools}
}

func (e execution) contract() contract.ExecutionSpec {
	return contract.ExecutionSpec{Main: contract.ExecutionMember(e.Main), Sidecars: sidecars(e.Sidecars)}
}

func sidecars(in []sidecar) []contract.Sidecar {
	var out []contract.Sidecar
	for _, s := range in {
		c := contract.Sidecar{Name: s.Name, Command: s.Command, Environment: s.Environment, Env: s.Env, MemoryGB: s.MemoryGB, Port: s.Port}
		if s.Readiness != nil {
			r := contract.Readiness(*s.Readiness)
			c.Readiness = &r
		}
		out = append(out, c)
	}
	return out
}

func (n needs) contract() contract.ResourceNeeds {
	out := contract.ResourceNeeds{Platform: contract.Platform(n.Platform), CPUCores: n.CPUCores, MinCPUCores: n.MinCPUCores, MemoryGB: n.MemoryGB,
		HostMemoryGB: n.HostMemoryGB, MinHostMemoryGB: n.MinHostMemoryGB, MinDeviceMemoryGB: n.MinDeviceMemoryGB, Memory: n.Memory,
		Tools: n.Tools, Network: n.Network}
	if n.GPU != nil {
		g := contract.GPUSelection{Devices: n.GPU.Devices, Count: n.GPU.Count, Shardable: n.GPU.Shardable}
		out.GPU = &g
	}
	return out
}

func targets(in []target) []contract.ExecutionTarget {
	var out []contract.ExecutionTarget
	for _, t := range in {
		out = append(out, contract.ExecutionTarget(t))
	}
	return out
}

func (m manifest) contract() contract.FileManifest {
	if m == nil {
		return nil
	}
	out := contract.FileManifest{}
	for k, v := range m {
		out[k] = contract.FileRef{SHA256: v.SHA256, SizeBytes: v.SizeBytes}
	}
	return out
}

func (x extension) contract() contract.Extension {
	out := contract.Extension{Name: x.Name, Version: x.Version, Purpose: x.Purpose, Platforms: x.Platforms, MemoryGB: x.MemoryGB,
		HostMemoryGB: x.HostMemoryGB, Resumable: x.Resumable, Setup: x.Setup, Run: x.Run, Check: x.Check, Outputs: x.Outputs,
		Assets: x.Assets.contract(), DefaultClass: x.DefaultClass, Baselines: baselines(x.Baselines), Notes: x.Notes,
		RequirementReasons: x.RequirementReasons, Isolation: x.Isolation, Reason: x.Reason}
	if x.PlatformBaselines != nil {
		out.PlatformBaselines = map[string]map[string]contract.ExtensionBaseline{}
		for k, v := range x.PlatformBaselines {
			out.PlatformBaselines[k] = baselines(v)
		}
	}
	for _, v := range x.Variants {
		cv := contract.ExtensionVariant{Target: contract.ExecutionTarget(v.Target), Needs: v.Needs.contract(), Execution: v.Execution.contract(),
			Setup: v.Setup, Check: v.Check, Baselines: baselines(v.Baselines)}
		if v.Environments != nil {
			cv.Environments = map[string]contract.EnvironmentRecipe{}
			for k, r := range v.Environments {
				cv.Environments[k] = contract.EnvironmentRecipe{Backend: r.Backend, Environment: r.Environment, Manifest: r.Manifest,
					LockFile: r.LockFile, Python: r.Python, Binary: r.Binary, Build: r.Build, Platform: v.Target.Platform}
			}
		}
		if v.Quality != nil {
			cv.Quality = map[string]map[string]contract.QualityMeasurement{}
			for k, m := range v.Quality {
				cv.Quality[k] = map[string]contract.QualityMeasurement{}
				for n, q := range m {
					cv.Quality[k][n] = contract.QualityMeasurement(q)
				}
			}
		}
		if v.References != nil {
			cv.References = map[string]contract.WorkReference{}
			for k, r := range v.References {
				cv.References[k] = contract.WorkReference(r)
			}
		}
		out.Variants = append(out.Variants, cv)
	}
	return out
}

func baselines(in map[string]baseline) map[string]contract.ExtensionBaseline {
	if in == nil {
		return nil
	}
	out := map[string]contract.ExtensionBaseline{}
	for k, b := range in {
		out[k] = contract.ExtensionBaseline(b)
	}
	return out
}

// LegacyFingerprint is r6.77's submission fingerprint of a folded spec: the
// SHA-256 of its JSON in r6.77's own field order, without key and authoring
// origin. r6.77 stored it for every keyed submission before resolving the
// spec, so a consumer's resend of an imported keyed job matches it.
func LegacyFingerprint(s contract.Spec) string {
	data, err := LegacySubmissionJSON(s)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// LegacySubmissionJSON exposes the original field order for streaming
// a keyed retry whose file dictionary is held outside the typed spec.
func LegacySubmissionJSON(s contract.Spec) ([]byte, error) {
	data, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	var r spec // r6.77's layout, field for field
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, err
	}
	if r.AuthoringOrigin == "command" && len(r.Outputs) > 0 && len(r.Files) == 0 {
		// r6.77's `myce run --output` sent its output names as the job's one
		// stored file, which v7's run doesn't send; r6.77 fingerprinted that.
		r.Files = manifest{runOutputManifest: runOutputs(r.Outputs)}
	}
	r.SubmissionKey, r.AuthoringOrigin = "", ""
	r.JobPriority = "" // r6.77 had only the legacy priority class.
	return json.Marshal(r)
}

// runOutputManifest is the file r6.77's `myce run --output` attached: the
// sorted output names, one per line.
const runOutputManifest = ".myce-outputs"

func runOutputs(outputs map[string]string) fileRef {
	body := strings.Join(slices.Sorted(maps.Keys(outputs)), "\n") + "\n"
	sum := sha256.Sum256([]byte(body))
	return fileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(body))}
}

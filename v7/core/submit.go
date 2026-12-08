package core

import (
	"context"
	"encoding/json"
	"path"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

var (
	keyPattern   = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	piecePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	classes      = []string{"production", "deadline", "experiment", "ci", "test", "batch", "rollout", "eval"}
	platforms    = []string{"cuda", "xpu", "metal", "cpu", "fake"}
)

// NotifySetting prefixes the setting that holds a job's --notify target.
const NotifySetting = "completion_target/"

// piecePrefix names a piece's own stored files in a fan-out spec.
const piecePrefix = ".myce-pieces/"

const (
	defaultStartWindow = 150 * time.Second
	maxStartWindow     = time.Hour
)

// Submit creates a job, or returns the one already bound to its
// (project, submission_key). The binding is committed before the reply.
func (q *Queue) Submit(ctx context.Context, r contract.SubmitRequest) (contract.Job, error) {
	spec, fp, err := prepare(r.Spec)
	if err != nil {
		return contract.Job{}, err
	}
	q.mu.Lock()
	if j, done, err := q.replay(spec, fp); done || err != nil {
		q.mu.Unlock()
		return j, err
	}
	ext, err := q.resolveExtension(&spec)
	if err != nil {
		q.mu.Unlock()
		return contract.Job{}, err
	}
	epoch := q.epoch
	q.mu.Unlock()

	// Pure and byte-checking work, outside the lock.
	if _, err := q.cfg.Variants(spec, ext); err != nil {
		return contract.Job{}, err
	}
	if err := q.statAll(ctx, "files", spec.Files); err != nil {
		return contract.Job{}, err
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	if j, done, err := q.replay(spec, fp); done || err != nil {
		return j, err
	}
	for _, ref := range spec.Files {
		if q.condemned[ref.SHA256] || q.fence[ref.SHA256] > epoch {
			return contract.Job{}, &contract.APIError{Status: 503, Code: "file_store_busy", Field: "files", RetryAfter: time.Second,
				Message: "a named file is being removed by retention; upload it again and resubmit"}
		}
	}
	var id string
	err = q.tx(func(w *txn) error {
		if spec.After != nil {
			if err := q.checkProducer(spec); err != nil {
				return err
			}
		}
		j := q.newJob(w, spec, fp, r.NotifyTarget)
		id = j.ID
		if r.NotifyTarget != "" {
			// The completion target, read by package api's delivery.
			target, _ := json.Marshal(r.NotifyTarget)
			w.extra = append(w.extra, func(tx *store.Tx) error { return tx.Put(store.Settings, NotifySetting+id, json.RawMessage(target)) })
		}
		if spec.SubmissionKey != "" {
			w.extra = append(w.extra, func(tx *store.Tx) error {
				return tx.PutSubmission(&store.Submission{Project: spec.Project, Key: spec.SubmissionKey, Fingerprint: fp, Job: id})
			})
		}
		return nil
	})
	if err != nil {
		return contract.Job{}, err
	}
	return q.projectID(id), nil
}

// replay answers a keyed submit whose key is already bound or reserved.
func (q *Queue) replay(spec contract.Spec, fp string) (contract.Job, bool, error) {
	if spec.SubmissionKey == "" {
		return contract.Job{}, false, nil
	}
	sub := q.submission(spec.Project, spec.SubmissionKey)
	switch {
	case sub == nil:
		return contract.Job{}, false, nil
	case sub.Job == "":
		// Cancelled before submission: the key binds to a cancelled job.
		var id string
		err := q.tx(func(w *txn) error {
			now := w.now
			j := &store.Job{ID: newID(), Spec: contract.Spec{Project: sub.Project, SubmissionKey: sub.Key}, State: contract.StateCancelled,
				Queued: now, CancelledAt: sub.CancelledAt, FinishedAt: tptr(now), Reason: "cancelled before submission"}
			w.create(j)
			id = j.ID
			bound := *sub
			bound.Job, bound.Fingerprint = id, fp
			w.extra = append(w.extra, func(tx *store.Tx) error { return tx.PutSubmission(&bound) })
			return nil
		})
		if err != nil {
			return contract.Job{}, true, err
		}
		return q.projectID(id), true, nil
	case sub.CancelledAt == nil && sub.Fingerprint != fp:
		return contract.Job{}, true, apiErr(409, contract.CodeSubmissionConflict, "submission key is already bound to a different job spec")
	}
	return q.projectID(sub.Job), true, nil
}

func (q *Queue) submission(project, key string) *store.Submission {
	var s *store.Submission
	q.db.Read(func(tx *store.Tx) error {
		var err error
		s, err = tx.Submission(project, key)
		return err
	})
	return s
}

// resolveExtension binds `extension: name@version` to its registered digest.
func (q *Queue) resolveExtension(s *contract.Spec) (*contract.Extension, error) {
	if s.Extension == "" && s.ExtensionDigest == "" {
		return nil, nil
	}
	if s.ExtensionDigest == "" {
		name, version, _ := strings.Cut(s.Extension, "@")
		for _, e := range q.exts {
			if e.Name == name && (version == "" || e.Version == version) {
				s.ExtensionDigest = e.Digest
			}
		}
	}
	e, ok := q.exts[s.ExtensionDigest]
	if !ok {
		return nil, fieldErr("extension_unknown", "extension", "the extension is not registered")
	}
	return &e, nil
}

// statAll checks that every file is in the store. Call without q.mu.
func (q *Queue) statAll(ctx context.Context, field string, files contract.FileManifest) error {
	if q.cfg.Blobs == nil {
		if len(files) > 0 {
			return fieldErr(contract.CodeArtifactUnknown, field, "the queue has no file store")
		}
		return nil
	}
	for name, ref := range files {
		ok, err := q.cfg.Blobs.Stat(ctx, ref)
		if err != nil {
			return err
		}
		if !ok {
			return fieldErr(contract.CodeArtifactUnknown, field, "file "+name+" is not in the store; upload it first")
		}
	}
	return nil
}

// newJob creates a job (and its pieces) in w.
func (q *Queue) newJob(w *txn, spec contract.Spec, fp, notify string) *store.Job {
	j := &store.Job{ID: newID(), Spec: spec, State: contract.StateQueued, Queued: w.now, WaitingSince: w.now, Fingerprint: fp, Notify: notify}
	w.create(j)
	w.see = append(w.see, refs(spec.Files)...)
	if spec.FanOut != nil {
		for _, p := range spec.FanOut.Pieces {
			c := spec
			c.FanOut, c.SubmissionKey, c.AuthoringOrigin = nil, "", "fan_out_child"
			if spec.ExtensionDigest != "" {
				c.Args = append(slices.Clone(spec.Args), p.Args...)
			} else {
				c.Run.Command = append(slices.Clone(spec.Run.Command), p.Args...)
			}
			c.Files = pieceFiles(spec.Files, p.Key)
			child := &store.Job{ID: newID(), Spec: c, State: contract.StateQueued, Queued: w.now, WaitingSince: w.now, Parent: j.ID, Piece: p.Key}
			w.create(child)
			j.Children = append(j.Children, child.ID)
			q.ready(w, child)
		}
		return j
	}
	q.ready(w, j)
	return j
}

// ready binds a new job's producer edge, or starts its start window.
func (q *Queue) ready(w *txn, j *store.Job) {
	if j.Spec.After == nil {
		q.markReady(w, j)
		return
	}
	j.Dependency = &contract.DependencyState{State: "blocked"}
	q.bindDependency(w, j)
}

// markReady starts a production job's start window: paused and `after:`
// waits never count against it.
func (q *Queue) markReady(w *txn, j *store.Job) {
	if j.Spec.Class != "production" || j.StartBy != nil {
		return
	}
	if j.Spec.StartBy != nil {
		j.StartBy = j.Spec.StartBy
		return
	}
	window := defaultStartWindow
	if d, err := time.ParseDuration(j.Spec.StartWindow); err == nil && d > 0 {
		window = d
	}
	j.StartBy = tptr(w.now.Add(window))
}

func pieceFiles(files contract.FileManifest, key string) contract.FileManifest {
	out := contract.FileManifest{}
	for name, ref := range files {
		if rest, ok := strings.CutPrefix(name, piecePrefix+key+"/"); ok {
			out[rest] = ref
		} else if !strings.HasPrefix(name, piecePrefix) {
			out[name] = ref
		}
	}
	return out
}

func refs(m contract.FileManifest) []contract.FileRef {
	out := make([]contract.FileRef, 0, len(m))
	for _, r := range m {
		out = append(out, r)
	}
	return out
}

// checkProducer validates an `after:` edge against its producer.
func (q *Queue) checkProducer(s contract.Spec) error {
	a := s.After
	p := q.jobs[a.Job]
	if p == nil {
		p = q.storedJob(a.Job)
	}
	if p == nil || p.Spec.Project != s.Project || p.Parent != "" {
		return fieldErr(contract.CodeRequestInvalid, "after", "after.job must be the full ID of a job in the same project, not a piece")
	}
	if a.Piece != "" && (p.Spec.FanOut == nil || !slices.ContainsFunc(p.Spec.FanOut.Pieces, func(x contract.FanOutPiece) bool { return x.Key == a.Piece })) {
		return fieldErr(contract.CodeRequestInvalid, "after", "after.piece is not declared by the producer")
	}
	for _, source := range a.Outputs {
		name := source
		if p.Spec.FanOut != nil && a.Piece == "" {
			_, name, _ = strings.Cut(source, "/")
		}
		if _, ok := p.Spec.Outputs[name]; !ok {
			return fieldErr(contract.CodeRequestInvalid, "after", "after output "+source+" is not declared by the producer")
		}
	}
	return nil
}

// ---- validation ------------------------------------------------------------

// prepare folds, normalizes and validates a submitted spec and returns it
// with its submission fingerprint. It reads nothing but the spec.
func prepare(s contract.Spec) (contract.Spec, string, error) {
	if err := fold(&s); err != nil {
		return s, "", err
	}
	if err := normalizeClass(&s); err != nil {
		return s, "", err
	}
	if err := validate(s); err != nil {
		return s, "", err
	}
	return s, store.Fingerprint(s), nil
}

// fold moves `advanced:` onto the flat spec fields (MY-54). A field set in
// both places with different values is refused.
func fold(s *contract.Spec) error {
	a := s.Advanced
	s.Advanced = nil
	if a == nil {
		return nil
	}
	flat := reflect.ValueOf(s).Elem()
	nested := reflect.ValueOf(a).Elem()
	for i := range nested.NumField() {
		f := nested.Type().Field(i)
		v := nested.Field(i)
		if f.Name == "Pin" || f.Name == "Exclusive" || v.IsZero() {
			continue
		}
		target := flat.FieldByName(f.Name)
		if !target.IsValid() {
			return errorf("advanced.%s has no spec field", f.Name)
		}
		if !target.IsZero() && !reflect.DeepEqual(target.Interface(), v.Interface()) {
			key, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			return fieldErr("job_spec_invalid", key, key+" is set at top level and under advanced with different values; keep only advanced."+key)
		}
		target.Set(v)
	}
	switch a.Exclusive {
	case "":
	case "device":
		s.ExclusiveDevice = true
	default:
		// The spec has no stored form for a whole-host exclusive yet.
		return fieldErr("job_spec_invalid", "exclusive", "advanced.exclusive must be device")
	}
	if p := a.Pin; p != nil {
		if strings.TrimSpace(p.Reason) == "" {
			return fieldErr("job_placement_invalid", "pin", "advanced.pin needs a reason")
		}
		key, n := "", 0
		for k, v := range map[string]string{"host": p.Host, "device": p.Device, "target": p.Target} {
			if v != "" {
				key, n = k, n+1
			}
		}
		if n != 1 {
			return fieldErr("job_placement_invalid", "pin", "advanced.pin names exactly one of host, device or target")
		}
		switch key {
		case "host":
			s.AllowedMachines = []string{p.Host}
		case "device":
			gpu := contract.GPUSelection{}
			if s.Needs.GPU != nil {
				gpu = *s.Needs.GPU
			}
			gpu.Devices = []string{p.Device}
			s.Needs.GPU = &gpu
		case "target":
			parts := strings.Split(p.Target, "/")
			if len(parts) != 3 {
				return fieldErr("job_placement_invalid", "pin", "a target pin is os/arch/platform")
			}
			s.Targets = []contract.ExecutionTarget{{OS: parts[0], Arch: parts[1], Platform: parts[2]}}
		}
		reasons := map[string]string{}
		for k, v := range s.RequirementReasons {
			reasons[k] = v
		}
		reasons[key] = p.Reason
		s.RequirementReasons = reasons
	}
	return nil
}

func normalizeClass(s *contract.Spec) error {
	if strings.TrimSpace(s.Project) == "" || strings.Contains(s.Project, "/") {
		return fieldErr("job_project_invalid", "project", "project is required and cannot contain a slash")
	}
	if s.Priority != "" && !slices.Contains(classes[:3], s.Priority) {
		return fieldErr("job_priority_invalid", "priority", "priority must be production, deadline or experiment")
	}
	if s.Class != "" && s.Priority != "" && s.Class != s.Priority {
		return fieldErr("job_class_invalid", "class", "class and priority must agree")
	}
	if s.Class == "" {
		s.Class = s.Priority
	}
	if s.Class == "" {
		s.Class = "experiment"
	}
	if !slices.Contains(classes, s.Class) {
		return fieldErr("job_class_invalid", "class", "class must be one of "+strings.Join(classes, ", "))
	}
	if s.Priority == "" && slices.Contains(classes[:3], s.Class) {
		s.Priority = s.Class
	}
	return nil
}

func validate(s contract.Spec) error {
	if s.SubmissionKey != "" && !keyPattern.MatchString(s.SubmissionKey) {
		return &contract.APIError{Status: 400, Code: contract.CodeSubmissionInvalid, Message: "submission key must be 1-128 characters from A-Z, a-z, 0-9, dot, underscore, colon or hyphen"}
	}
	extension := s.Extension != "" || s.ExtensionDigest != ""
	hasRun, hasExec := len(s.Run.Command) > 0, s.Execution != nil && len(s.Execution.Main.Command) > 0
	if hasRun && hasExec || !hasRun && !hasExec && !extension {
		return fieldErr("job_execution_invalid", "run", "run or execution must describe one command")
	}
	switch s.Isolation {
	case "", "sandboxed", "ci":
	case "unsandboxed":
		if strings.TrimSpace(s.Reason) == "" {
			return fieldErr("job_execution_invalid", "isolation", "isolation: unsandboxed needs a reason")
		}
	default:
		return fieldErr("job_execution_invalid", "isolation", "isolation must be sandboxed, ci or unsandboxed")
	}
	individual := s.Resumable && !extension && s.FanOut == nil && s.After == nil && s.WorkerData == ""
	if !(individual && s.CheckpointPolicy == "local_files" || !individual && s.CheckpointPolicy == "") {
		return fieldErr(contract.CodeCheckpointPolicy, "checkpoint", "a resumable individual plain command declares advanced.checkpoint: local_files; other jobs declare no checkpoint")
	}
	switch s.WorkerData {
	case "":
	case "ephemeral":
		if s.Resumable {
			return fieldErr("job_worker_data_unsupported", "worker_data", "ephemeral worker data requires non-resumable work")
		}
	default:
		return fieldErr("job_worker_data_unsupported", "worker_data", "worker_data must be ephemeral")
	}
	p := s.Needs.Platform
	for _, name := range append(slices.Clone(p.Required), p.Preferred...) {
		if !slices.Contains(platforms, name) {
			return fieldErr("job_platform_invalid", "needs.platform", "unknown platform "+name)
		}
	}
	if p.Any && len(p.Required) > 0 || len(p.Required) > 0 && len(p.Preferred) > 0 {
		return fieldErr("job_platform_invalid", "needs.platform", "needs.platform takes one of a platform, required, preferred or any")
	}
	if g := s.Needs.GPU; g != nil && g.Count != nil && *g.Count > 1 {
		return fieldErr("gpu_count_unsupported", "needs.gpu.count", "omit needs.gpu.count: state memory_gb, and work no single card holds gets several cards of one host")
	}
	if s.AllowCPUFallback && (extension || s.Needs.MinDeviceMemoryGB > 0 || s.Needs.GPU != nil && len(s.Needs.GPU.Devices) > 0) {
		return fieldErr("job_placement_invalid", "allow_cpu_fallback", "allow_cpu_fallback applies to plain commands without a device minimum or device pin")
	}
	for field, text := range map[string]string{"wall_time": s.WallTime, "start_window": s.StartWindow} {
		if text == "" {
			continue
		}
		d, err := time.ParseDuration(text)
		if err != nil || d <= 0 {
			return fieldErr(contract.CodeRequestInvalid, field, field+" must be a positive duration")
		}
		if field == "start_window" && d > maxStartWindow {
			return fieldErr(contract.CodeRequestInvalid, field, "start_window is at most 1h")
		}
	}
	if s.MemoryLimitGB != nil && *s.MemoryLimitGB <= 0 {
		return fieldErr(contract.CodeRequestInvalid, "memory_limit_gb", "memory_limit_gb must be positive")
	}
	if f := s.FanOut; f != nil {
		if len(f.Pieces) == 0 || len(f.Pieces) > 256 || f.MaxConcurrency < 0 || f.MaxConcurrency > 256 {
			return fieldErr(contract.CodeRequestInvalid, "pieces", "pieces takes 1 to 256 pieces")
		}
		seen := map[string]bool{}
		for _, p := range f.Pieces {
			if !piecePattern.MatchString(p.Key) || seen[p.Key] {
				return fieldErr(contract.CodeRequestInvalid, "pieces", "piece keys must be unique lowercase names")
			}
			seen[p.Key] = true
		}
		for name := range s.Files {
			if rest, ok := strings.CutPrefix(name, piecePrefix); ok {
				key, dest, _ := strings.Cut(rest, "/")
				if !seen[key] || dest == "" {
					return fieldErr(contract.CodeRequestInvalid, "files", "stored piece file "+name+" must be "+piecePrefix+"KEY/DEST")
				}
			}
		}
	}
	if a := s.After; a != nil {
		if a.Job == "" || len(a.Outputs) == 0 || s.FanOut != nil && a.Piece != "" {
			return fieldErr(contract.CodeRequestInvalid, "after", "after names one producer job and maps its outputs; a fan-out consumer takes the whole producer")
		}
		for local, source := range a.Outputs {
			if !cleanName(local) || !cleanName(source) {
				return fieldErr(contract.CodeRequestInvalid, "after", "after outputs need clean relative names")
			}
			if _, ok := s.Files[local]; ok {
				return fieldErr(contract.CodeRequestInvalid, "after", "after input "+local+" overlaps a job file")
			}
		}
	}
	return nil
}

func cleanName(name string) bool {
	return name != "" && !path.IsAbs(name) && path.Clean(name) == name && name != "." && !strings.HasPrefix(name, "../") && name != ".."
}

package core

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"path"
	"path/filepath"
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
	classes      = []string{"production", "interactive", "deadline", "experiment", "ci", "test", "batch", "rollout", "eval"}
	priorities   = []string{"production", "deadline", "experiment"}
	platforms    = []string{"cuda", "xpu", "metal", "cpu", "fake"}
)

// piecePrefix names a piece's own stored files in a fan-out spec.
const piecePrefix = ".myce-pieces/"

const (
	defaultStartWindow = 150 * time.Second
	maxStartWindow     = time.Hour
)

// Submit creates a job, or returns the one already bound to its
// (project, submission_key). The binding is committed before the reply.
func (q *Queue) Submit(ctx context.Context, r contract.SubmitRequest) (contract.Job, error) {
	// A keyed repeat wins over every preparation error, as in r6.77: fold
	// and check the key, answer a bound key, and only then validate.
	submitted := r.Spec
	foldErr := submitted.FoldAdvanced(nil)
	var keyErr error
	if submitted.SubmissionKey != "" && !keyPattern.MatchString(submitted.SubmissionKey) {
		keyErr = &contract.APIError{Status: 400, Code: contract.CodeSubmissionInvalid, Message: "submission key must be 1-128 characters from A-Z, a-z, 0-9, dot, underscore, colon or hyphen"}
	}
	fp := store.Fingerprint(submitted)
	q.mu.Lock()
	if keyErr == nil && foldErr == nil {
		if id, done, err := q.replay(submitted, fp); done || err != nil {
			q.mu.Unlock()
			return q.replied(id, err)
		}
	}
	q.mu.Unlock()
	spec, specErr := prepare(submitted)
	q.mu.Lock()
	ext, extErr := q.resolveExtension(&spec)
	epoch := q.epoch
	q.mu.Unlock()

	// The independent checks all run, and filesystem work stays outside q.mu.
	var variants []contract.Variant
	var variantsErr error
	if extErr == nil {
		variants, variantsErr = q.cfg.Variants(spec, ext)
	}
	var feasibleErr error
	if foldErr == nil && specErr == nil && extErr == nil && variantsErr == nil && len(variants) > 0 {
		q.mu.Lock()
		feasibleErr = q.checkFeasible(spec, variants)
		q.mu.Unlock()
	}
	files := stored(spec)
	filesErr := q.statAll(ctx, "files", false, files)
	var inputErrs []error
	if q.cfg.CheckInputs != nil {
		inputErrs = q.cfg.CheckInputs(ctx, spec)
	}
	preflight := contract.ValidationErrors(append([]error{foldErr, keyErr, specErr, extErr, variantsErr, feasibleErr, filesErr}, inputErrs...)...)
	if spec.After == nil && preflight != nil {
		return contract.Job{}, preflight
	}
	var jobs []*store.Job
	if preflight == nil {
		jobs = prepareJobs(spec, fp, r.NotifyTarget)
	}

	for {
		rows, err := q.producerRows(spec.After)
		if err != nil {
			return contract.Job{}, err
		}
		q.mu.Lock()
		if keyErr == nil && foldErr == nil {
			if id, done, err := q.replay(submitted, fp); done || err != nil {
				q.mu.Unlock()
				return q.replied(id, err)
			}
		}
		if !q.rowsCurrent(rows) {
			q.mu.Unlock()
			continue // the producer finished since its rows were read
		}
		var id string
		err = q.tx(func(w *txn) error {
			w.rows = rows
			if spec.After != nil {
				if err := contract.ValidationErrors(preflight, q.checkProducer(w, spec)); err != nil {
					return err
				}
			}
			if err := q.fenced("files", epoch, files); err != nil {
				return err
			}
			j := q.createJobs(w, jobs)
			id = j.ID
			if spec.SubmissionKey != "" {
				w.extra = append(w.extra, func(tx *store.Tx) error {
					return tx.PutSubmission(&store.Submission{Project: spec.Project, Key: spec.SubmissionKey, Fingerprint: fp, Job: id})
				})
			}
			return nil
		})
		q.mu.Unlock()
		return q.replied(id, err)
	}
}

// producerRows reads, without q.mu, the rows an `after:` edge resolves
// against once its producer has left memory: the producer and, when that
// fan-out has finished, the piece the edge selects. A live producer is
// read from memory instead.
func (q *Queue) producerRows(a *contract.PieceDependency) (map[string]*store.Job, error) {
	rows := map[string]*store.Job{}
	if a == nil {
		return rows, nil
	}
	return rows, q.db.Read(func(tx *store.Tx) error {
		return readProducer(tx, a, rows)
	})
}

// readProducer adds an edge's stored producer rows to rows.
func readProducer(tx *store.Tx, a *contract.PieceDependency, rows map[string]*store.Job) error {
	p, err := tx.Job(a.Job)
	if err != nil || p == nil {
		return err
	}
	rows[p.ID] = p
	if a.Piece == "" || !p.State.Terminal() {
		return nil
	}
	for _, id := range p.Children {
		c, err := tx.Job(id)
		if err != nil {
			return err
		}
		if c != nil && c.Piece == a.Piece {
			rows[id] = c
			return nil
		}
	}
	return nil
}

// rowsCurrent reports rows read before the lock that still say what memory
// would: each is finished (a finished row never changes) or live in memory,
// which a write reads first. Caller holds q.mu.
func (q *Queue) rowsCurrent(rows map[string]*store.Job) bool {
	for id, r := range rows {
		if !r.State.Terminal() && q.jobs[id] == nil {
			return false
		}
	}
	return true
}

// replied is the detailed reply for the job a call bound, read after the
// caller released q.mu.
func (q *Queue) replied(id string, err error) (contract.Job, error) {
	if err != nil {
		return contract.Job{}, err
	}
	return q.reply(id), nil
}

// replay finds the job a keyed submit whose key is already bound or
// reserved answers with. spec is the folded spec as submitted. A binding
// imported from r6.77 is matched by r6.77's own as-submitted fingerprint.
func (q *Queue) replay(spec contract.Spec, fp string) (string, bool, error) {
	if spec.SubmissionKey == "" {
		return "", false, nil
	}
	sub := q.submission(spec.Project, spec.SubmissionKey)
	switch {
	case sub == nil:
		return "", false, nil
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
			return "", true, err
		}
		return id, true, nil
	case sub.CancelledAt == nil && sub.Legacy != "" && q.cfg.LegacyFingerprint(spec) != sub.Legacy,
		sub.CancelledAt == nil && sub.Legacy == "" && sub.Fingerprint != fp:
		return "", true, apiErr(409, contract.CodeSubmissionConflict, "submission key is already bound to a different job spec")
	}
	return sub.Job, true, nil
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
		return nil, fieldErr("extension_unknown", "extension", fmt.Sprintf("extension %q is not registered", cmp.Or(s.Extension, s.ExtensionDigest)))
	}
	return &e, nil
}

// statAll checks that every file is in the store. A file the store never
// had is refused for good. A worker report (held) names files the worker
// uploaded and still has: when retention removed them since, the worker is
// told to upload them again and retry. Call without q.mu.
func (q *Queue) statAll(ctx context.Context, field string, held bool, files contract.FileManifest) error {
	if q.cfg.Blobs == nil {
		if len(files) > 0 {
			return fieldErr(contract.CodeArtifactUnknown, field, "the queue has no file store")
		}
		return nil
	}
	var findings []error
	for _, name := range slices.Sorted(maps.Keys(files)) {
		ref := files[name]
		ok, err := q.cfg.Blobs.Stat(ctx, ref)
		if err != nil {
			if held {
				return err
			}
			findings = append(findings, fieldErr(contract.CodeArtifactUnknown, field, fmt.Sprintf("file %q (%s) could not be verified", name, ref.SHA256)))
			continue
		}
		if ok {
			continue
		}
		if held {
			expired, err := q.cfg.Blobs.Expired(ctx, ref)
			if err != nil {
				return err
			}
			if expired {
				return reupload(field)
			}
			return fieldErr(contract.CodeArtifactUnknown, field, "file "+name+" is not in the store; upload it first")
		}
		findings = append(findings, fieldErr(contract.CodeArtifactUnknown, field, fmt.Sprintf("file %q (%s) is not in the store; upload it first", name, ref.SHA256)))
	}
	return contract.ValidationErrors(findings...)
}

// fenced refuses, as retryable, files that retention condemned or whose
// condemnation changed since epoch. The caller checked their bytes outside
// the lock, where the sweep may have removed them since; the sender uploads
// them again and retries. Caller holds q.mu.
func (q *Queue) fenced(field string, epoch uint64, files ...contract.FileManifest) error {
	for _, m := range files {
		for _, ref := range m {
			if q.condemned[ref.SHA256] || q.fence[ref.SHA256] > epoch {
				return reupload(field)
			}
		}
	}
	return nil
}

// reupload is the retryable refusal of named bytes retention removed or is
// removing: the sender uploads them again and retries.
func reupload(field string) error {
	return &contract.APIError{Status: 503, Code: contract.CodeFileStoreBusy, Field: field, RetryAfter: time.Second,
		Message: "a named file was removed by retention or is being removed; upload it again and retry"}
}

// prepareJobs freezes each piece's execution identity before taking q.mu.
func prepareJobs(spec contract.Spec, fp, notify string) []*store.Job {
	sib := siblingRecipe(spec)
	j := &store.Job{ID: newID(), Spec: spec, WorkRecipe: sib, MemoryRecipe: memoryRecipe(spec), Fingerprint: fp, Notify: notify}
	jobs := []*store.Job{j}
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
			child := &store.Job{ID: newID(), Spec: c, WorkRecipe: sib, MemoryRecipe: memoryRecipe(c), Parent: j.ID, Piece: p.Key}
			jobs = append(jobs, child)
			j.Children = append(j.Children, child.ID)
		}
	}
	return jobs
}

// createJobs records all prepared jobs together before resolving dependencies.
func (q *Queue) createJobs(w *txn, jobs []*store.Job) *store.Job {
	for _, j := range jobs {
		j.State, j.Queued, j.WaitingSince = contract.StateQueued, w.now, w.now
		w.create(j)
	}
	parent := jobs[0]
	w.see = append(w.see, refs(stored(parent.Spec))...)
	q.ready(w, parent)
	return parent
}

// ready resolves a new job's producer edge, or starts its start window. A
// fan-out's pieces share its edge, which is decided once, for the whole
// fan-out, after every piece exists.
func (q *Queue) ready(w *txn, j *store.Job) {
	if j.Spec.After == nil {
		for _, id := range j.Children {
			q.markReady(w, w.job(id))
		}
		if len(j.Children) == 0 {
			q.markReady(w, j)
		}
		return
	}
	j.Dependency = &contract.DependencyState{State: "blocked"}
	for _, id := range j.Children {
		w.job(id).Dependency = &contract.DependencyState{State: "blocked"}
	}
	q.resolve(w, j.ID)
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

// startBy is a production job's start deadline as of now. A wait for room
// or for a release the job caused is capacity, not a failed start: the
// deadline moves on while it lasts (r6.77 paused its relative window too).
func startBy(j *store.Job, now time.Time) *time.Time {
	if j.StartBy == nil || j.StartWait == nil {
		return j.StartBy
	}
	return tptr(j.StartBy.Add(now.Sub(*j.StartWait)))
}

// endStartWait ends a capacity wait, keeping the deadline it moved to.
func endStartWait(j *store.Job, now time.Time) {
	j.StartBy, j.StartWait = startBy(j, now), nil
}

// capacityWait names the plan's waits that pause a relative start window:
// room held by other work (including a project limit or a machine an
// operator took off), or a release in progress. A route that can't start
// at all, a silent machine and a slow launch still count against it.
func capacityWait(code string) bool {
	switch code {
	case contract.ReasonWaitingForRoom, contract.ReasonBehindHigher, contract.ReasonFasterElsewhere,
		contract.ReasonReleasing, contract.ReasonProjectLimit, contract.ReasonMachineOff:
		return true
	}
	return false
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

// stored is every file a spec names in the queue's store: its uploaded
// files and each shared input kept there (no NAS path, a digest). All are
// held, verified and indexed alike.
func stored(s contract.Spec) contract.FileManifest {
	out := contract.FileManifest{}
	for name, ref := range s.Files {
		out[name] = ref
	}
	for name, in := range s.SharedInputs {
		if in.NAS == "" && in.SHA256 != "" {
			out["shared_inputs/"+name] = contract.FileRef{SHA256: in.SHA256, SizeBytes: in.SizeBytes}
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
func (q *Queue) checkProducer(w *txn, s contract.Spec) error {
	a := s.After
	p := w.view(a.Job)
	if p == nil || p.Spec.Project != s.Project || p.Parent != "" {
		return fieldErr(contract.CodeRequestInvalid, "after", "after.job must be the full ID of a job in the same project, not a piece")
	}
	var findings []error
	if a.Piece != "" && (p.Spec.FanOut == nil || !slices.ContainsFunc(p.Spec.FanOut.Pieces, func(x contract.FanOutPiece) bool { return x.Key == a.Piece })) {
		findings = append(findings, fieldErr(contract.CodeRequestInvalid, "after", fmt.Sprintf("after.piece %q is not declared by the producer", a.Piece)))
	}
	for _, dest := range slices.Sorted(maps.Keys(a.Outputs)) {
		source := a.Outputs[dest]
		name := source
		if p.Spec.FanOut != nil && a.Piece == "" {
			_, name, _ = strings.Cut(source, "/")
		}
		if _, ok := p.Spec.Outputs[name]; !ok {
			findings = append(findings, fieldErr(contract.CodeRequestInvalid, "after", fmt.Sprintf("after output %q is not declared by the producer", source)))
		}
	}
	return contract.ValidationErrors(findings...)
}

// ---- validation ------------------------------------------------------------

// prepare normalizes and validates a folded spec. It reads nothing but the
// spec.
func prepare(s contract.Spec) (contract.Spec, error) {
	s.FoldDiagnostics()
	classErr := normalizeClass(&s)
	return s, contract.ValidationErrors(classErr, validate(s))
}

func normalizeClass(s *contract.Spec) error {
	if strings.TrimSpace(s.Project) == "" || strings.Contains(s.Project, "/") {
		return fieldErr("job_project_invalid", "project", "project is required and cannot contain a slash")
	}
	if s.Priority != "" && !slices.Contains(priorities, s.Priority) {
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
	if s.Priority == "" && slices.Contains(priorities, s.Class) {
		s.Priority = s.Class
	}
	return nil
}

func validate(s contract.Spec) error {
	var findings []error
	extension := s.Extension != "" || s.ExtensionDigest != ""
	hasRun, hasExec := len(s.Run.Command) > 0, s.Execution != nil && len(s.Execution.Main.Command) > 0
	if hasRun && hasExec || !hasRun && !hasExec && !extension {
		findings = append(findings, fieldErr("job_execution_invalid", "run", "run or execution must describe one command"))
	}
	workdirs := []string{s.Run.Workdir}
	if s.Execution != nil {
		workdirs = append(workdirs, s.Execution.Main.Workdir)
	}
	for _, wd := range workdirs {
		if wd != "" && !filepath.IsAbs(wd) && !filepath.IsLocal(wd) {
			findings = append(findings, fieldErr("workdir_invalid", "run.workdir", fmt.Sprintf("working directory %q leaves the staged source", wd)))
		}
	}
	switch s.Isolation {
	case "", "sandboxed", "ci":
	case "unsandboxed":
		if strings.TrimSpace(s.Reason) == "" {
			findings = append(findings, fieldErr("job_execution_invalid", "isolation", "isolation: unsandboxed needs a reason"))
		}
	default:
		findings = append(findings, fieldErr("job_execution_invalid", "isolation", "isolation must be sandboxed, ci or unsandboxed"))
	}
	individual := s.Resumable && !extension && s.FanOut == nil && s.After == nil && s.WorkerData == ""
	if !(individual && s.CheckpointPolicy == "local_files" || !individual && s.CheckpointPolicy == "") {
		findings = append(findings, fieldErr(contract.CodeCheckpointPolicy, "checkpoint", "a resumable individual plain command declares advanced.checkpoint: local_files; other jobs declare no checkpoint"))
	}
	switch s.WorkerData {
	case "":
	case contract.WorkerDataEphemeral:
		if s.Resumable {
			findings = append(findings, fieldErr("job_worker_data_unsupported", "worker_data", "ephemeral worker data requires non-resumable work"))
		}
	default:
		findings = append(findings, fieldErr("job_worker_data_unsupported", "worker_data", "worker_data must be ephemeral"))
	}
	p := s.Needs.Platform
	for _, name := range append(slices.Clone(p.Required), p.Preferred...) {
		if !slices.Contains(platforms, name) {
			findings = append(findings, fieldErr("job_platform_invalid", "needs.platform", "unknown platform "+name))
		}
	}
	if p.Any && len(p.Required) > 0 || len(p.Required) > 0 && len(p.Preferred) > 0 {
		findings = append(findings, fieldErr("job_platform_invalid", "needs.platform", "needs.platform takes one of a platform, required, preferred or any"))
	}
	for _, tool := range s.Needs.Tools {
		if strings.TrimSpace(tool) == "" {
			findings = append(findings, fieldErr("job_platform_invalid", "needs.tools", "each required tool must have a name"))
		}
	}
	if field, message := s.Needs.GPU.Invalid(); field != "" {
		findings = append(findings, fieldErr("gpu_selector_invalid", "needs.gpu."+field, message))
	}
	if s.AllowCPUFallback && (extension || s.Needs.MinDeviceMemoryGB > 0 || s.Needs.GPU != nil && len(s.Needs.GPU.Devices) > 0) {
		findings = append(findings, fieldErr("job_placement_invalid", "allow_cpu_fallback", "allow_cpu_fallback applies to plain commands without a device minimum or device pin"))
	}
	for _, v := range []struct{ field, text string }{{"wall_time", s.WallTime}, {"start_window", s.StartWindow}} {
		field, text := v.field, v.text
		if text == "" {
			continue
		}
		d, err := time.ParseDuration(text)
		if err != nil || d <= 0 {
			findings = append(findings, fieldErr(contract.CodeRequestInvalid, field, field+" must be a positive duration"))
			continue
		}
		if field == "start_window" && d > maxStartWindow {
			findings = append(findings, fieldErr(contract.CodeRequestInvalid, field, "start_window is at most 1h"))
		}
	}
	if s.MemoryLimitGB != nil && *s.MemoryLimitGB <= 0 {
		findings = append(findings, fieldErr(contract.CodeRequestInvalid, "memory_limit_gb", "memory_limit_gb must be positive"))
	}
	if f := s.FanOut; f != nil {
		if len(f.Pieces) == 0 || len(f.Pieces) > 256 || f.MaxConcurrency < 0 || f.MaxConcurrency > 256 {
			findings = append(findings, fieldErr(contract.CodeRequestInvalid, "pieces", "pieces takes 1 to 256 pieces"))
		}
		seen := map[string]bool{}
		for _, p := range f.Pieces {
			if !piecePattern.MatchString(p.Key) || seen[p.Key] {
				findings = append(findings, fieldErr(contract.CodeRequestInvalid, "pieces", "piece keys must be unique lowercase names"))
			}
			seen[p.Key] = true
		}
		for _, name := range slices.Sorted(maps.Keys(s.Files)) {
			if rest, ok := strings.CutPrefix(name, piecePrefix); ok {
				key, dest, _ := strings.Cut(rest, "/")
				if !seen[key] || dest == "" {
					findings = append(findings, fieldErr(contract.CodeRequestInvalid, "files", "stored piece file "+name+" must be "+piecePrefix+"KEY/DEST"))
				}
			}
		}
	}
	if a := s.After; a != nil {
		if a.Job == "" || len(a.Outputs) == 0 || s.FanOut != nil && a.Piece != "" {
			findings = append(findings, fieldErr(contract.CodeRequestInvalid, "after", "after names one producer job and maps its outputs; a fan-out consumer takes the whole producer"))
		}
		for _, local := range slices.Sorted(maps.Keys(a.Outputs)) {
			source := a.Outputs[local]
			if !cleanName(local) || !cleanName(source) {
				findings = append(findings, fieldErr(contract.CodeRequestInvalid, "after", fmt.Sprintf("after mapping %q -> %q needs clean relative names", local, source)))
			}
			if _, ok := s.Files[local]; ok {
				findings = append(findings, fieldErr(contract.CodeRequestInvalid, "after", "after input "+local+" overlaps a job file"))
			}
		}
	}
	return contract.ValidationErrors(findings...)
}

func cleanName(name string) bool {
	return name != "" && !path.IsAbs(name) && path.Clean(name) == name && name != "." && !strings.HasPrefix(name, "../") && name != ".."
}

func (q *Queue) allowedMachines(s contract.Spec) []string {
	allowed := s.AllowedMachines
	if allow, ok := q.policy.Allow[s.Project]; ok {
		if allowed == nil {
			return allow
		}
		return slices.DeleteFunc(slices.Clone(allowed), func(m string) bool { return !slices.Contains(allow, m) })
	}
	return allowed
}

func pinsOf(s contract.Spec) (host, device string) {
	if s.RequirementReasons["host"] != "" && len(s.AllowedMachines) == 1 {
		host = s.AllowedMachines[0]
	}
	if s.RequirementReasons["device"] != "" && s.Needs.GPU != nil && len(s.Needs.GPU.Devices) == 1 {
		device = s.Needs.GPU.Devices[0]
	}
	return host, device
}

func staticRAMCeiling(m *machine) uint64 {
	for _, p := range m.sample.Pools {
		if p.Name == "ram" && p.CapacityBytes > 0 {
			return p.CapacityBytes - min(p.CapacityBytes, p.ReserveBytes)
		}
	}
	return m.rec.Inventory.RAMBytes
}

func staticTargetMatch(s contract.Spec, v contract.Variant, m *machine, allowed []string, pinHost, pinDevice string) bool {
	inv := m.rec.Inventory
	if !v.Target.Matches(inv.Kind) {
		return false
	}
	if pinHost != "" && pinHost != m.rec.ID {
		return false
	}
	if allowed != nil && !slices.Contains(allowed, m.rec.ID) {
		return false
	}
	if slices.Contains(s.ExcludedMachines, m.rec.ID) {
		return false
	}
	if (v.Isolation == "sandboxed" || v.Isolation == "ci") && len(inv.Sandbox) == 0 {
		return false
	}
	if v.Cards == 0 {
		return true
	}
	var caps []uint64
	for _, d := range inv.Devices {
		if d.Platform == v.Target.Platform && (pinDevice == "" || d.ID == pinDevice) {
			caps = append(caps, d.MemoryBytes)
		}
	}
	if len(caps) == 0 {
		return false
	}
	unified := inv.Kind.MemoryLayout == "unified"
	total := max(v.MinDeviceBytes, v.FirstRunDevice)
	if unified {
		total = v.MinDeviceBytes
	}
	width, _ := contract.DeviceWidth(caps, total, v.Shardable && !unified)
	return width > 0
}

// checkFeasible rejects at submit any job no registered machine can ever run
// based on static fleet facts (MY-75). Transient states (off, silent, lending,
// busy, unprobed tools, temporary disk or owners' peak) never cause rejection.
// Caller holds q.mu.
func (q *Queue) checkFeasible(s contract.Spec, variants []contract.Variant) error {
	if len(q.machines) == 0 || len(variants) == 0 {
		return nil
	}
	allowed := q.allowedMachines(s)
	pinHost, pinDevice := pinsOf(s)
	reasons := map[string]bool{}
	var suggestShard, suggestPin, suggestTarget, suggestMemory bool
	for _, m := range q.machines {
		inv := m.rec.Inventory
		kind := inv.Kind
		ramCeil := staticRAMCeiling(m)
		maxCores := float64(inv.LogicalCPUs)
		if inv.Role == "interactive" && inv.SliceCores > 0 {
			maxCores = min(maxCores, inv.SliceCores)
		}
		var diskCeil uint64
		hasDisk := len(m.sample.Disk) > 0
		if hasDisk {
			diskCeil = ^uint64(0)
			for _, vol := range m.sample.Disk {
				if vol.TotalBytes > vol.FloorBytes {
					diskCeil = min(diskCeil, vol.TotalBytes-vol.FloorBytes)
				} else {
					diskCeil = 0
				}
			}
		}
		for _, v := range variants {
			if !v.Target.Matches(kind) {
				reasons["no variant for "+kind.OS+"/"+kind.Arch] = true
				suggestTarget = true
				continue
			}
			if pinHost != "" && pinHost != m.rec.ID {
				reasons["pinned to another host"] = true
				suggestPin = true
				continue
			}
			if allowed != nil && !slices.Contains(allowed, m.rec.ID) {
				reasons["not on the allow-list"] = true
				suggestPin = true
				continue
			}
			if slices.Contains(s.ExcludedMachines, m.rec.ID) {
				reasons["excluded"] = true
				suggestPin = true
				continue
			}
			if (v.Isolation == "sandboxed" || v.Isolation == "ci") && len(inv.Sandbox) == 0 {
				reasons["no sandbox"] = true
				continue
			}
			if float64(max(v.MinCPUCores, v.CPUCores)) > maxCores {
				reasons["too few cores"] = true
				continue
			}
			unified := kind.MemoryLayout == "unified"
			hostNeed := max(v.MinHostBytes, v.FirstRunHost)
			if unified && v.Cards > 0 {
				dev := max(v.FirstRunDevice, v.MinDeviceBytes)
				hostNeed = v.FirstRunHost + min(dev, ^uint64(0)-v.FirstRunHost)
				hostNeed = max(hostNeed, v.MinHostBytes)
			}
			if v.MinHostBytes > inv.RAMBytes || hostNeed > ramCeil {
				if unified && v.Cards > 0 {
					reasons[fmt.Sprintf("one %s card uses unified RAM: needs %s, %s ceiling after reserve",
						v.Target.Platform, gibBytes(hostNeed), gibBytes(ramCeil))] = true
				} else {
					reasons[fmt.Sprintf("needs %s RAM, exceeds %s ceiling", gibBytes(hostNeed), gibBytes(ramCeil))] = true
				}
				suggestMemory = true
				continue
			}
			if hasDisk && v.MinScratch > diskCeil {
				reasons["too little disk above the floor"] = true
				continue
			}
			if v.Cards > 0 {
				var caps []uint64
				var largest uint64
				for _, d := range inv.Devices {
					if d.Platform == v.Target.Platform && (pinDevice == "" || d.ID == pinDevice) {
						caps = append(caps, d.MemoryBytes)
						largest = max(largest, d.MemoryBytes)
					}
				}
				if len(caps) == 0 {
					reasons["no compatible "+v.Target.Platform+" card"] = true
					if pinDevice != "" {
						suggestPin = true
					} else {
						suggestTarget = true
					}
					continue
				}
				total := max(v.MinDeviceBytes, v.FirstRunDevice)
				if unified {
					total = v.MinDeviceBytes
				}
				width, _ := contract.DeviceWidth(caps, total, v.Shardable && !unified)
				if width == 0 {
					why := fmt.Sprintf("%s device memory exceeds the largest compatible %s card (%s)",
						gibBytes(total), v.Target.Platform, gibBytes(largest))
					switch {
					case unified:
						reasons[why+"; this host has one unified GPU"] = true
						suggestMemory = true
					case !v.Shardable:
						reasons[why+"; the command does not support sharding"] = true
						if w, _ := contract.DeviceWidth(caps, total, true); w > 0 {
							suggestShard = true
						} else {
							suggestMemory = true
						}
					case pinDevice != "":
						reasons[why+"; the job pins one card"] = true
						suggestPin = true
					default:
						reasons[why+"; too few compatible cards can hold an even split on one host"] = true
						suggestMemory = true
					}
					continue
				}
			}
			return nil // found at least one statically feasible (variant, machine) pair
		}
	}
	why := slices.Sorted(maps.Keys(reasons))
	var fixes []string
	if suggestShard {
		fixes = append(fixes, "set needs.gpu.shardable: true or lower device memory")
	}
	if suggestMemory {
		fixes = append(fixes, "lower needs.memory_gb / needs.host_memory_gb")
	}
	if suggestPin {
		fixes = append(fixes, "relax allowed_machines or host/device pin")
	}
	if suggestTarget {
		plats := map[string]bool{}
		for _, m := range q.machines {
			k := m.rec.Inventory.Kind
			if k.OS != "" {
				plats[k.OS+"/"+k.Arch+" ("+strings.Join(k.Platforms, ",")+")"] = true
			}
		}
		if len(plats) > 0 {
			fixes = append(fixes, "target an available fleet platform: "+strings.Join(slices.Sorted(maps.Keys(plats)), "; "))
		}
	}
	msg := "no machine in the fleet can run this job: " + strings.Join(why, "; ")
	if len(fixes) > 0 {
		msg += ". Fix: " + strings.Join(fixes, "; ")
	}
	return &contract.APIError{Status: 400, Code: contract.CodeNoQualifiedTarget, Message: msg}
}

func gibBytes(b uint64) string { return fmt.Sprintf("%.1f GiB", float64(b)/(1<<30)) }

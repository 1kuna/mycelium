package author

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/localfs"
)

// Refusal is a local refusal with the CLI exit code r6.77 gave it:
// 64 usage or invalid entry, 65 conflicting or changed intent, 75 busy.
type Refusal struct {
	Code    int
	Message string
}

func (r *Refusal) Error() string { return r.Message }
func (r *Refusal) ExitCode() int { return r.Code }

func refusal(code int, msg string) error { return &Refusal{code, msg} }

// CheckOSReason refuses a bare OS selector outside protected work.
func CheckOSReason(class string, hasDeadline bool, workerData string) error {
	if workerData == contract.WorkerDataEphemeral || class == "production" || class == "deadline" && hasDeadline {
		return nil
	}
	return refusal(64, "Mycelium picks the computer and avoids busy or held workers.\n"+
		"Remove --os if the same checks run on every system. A filtered test can pass without running anything.\n"+
		"If the checks need one system, say why with --os 'linux: tests Linux file locking'.\n"+
		"Already submitted? Use myce wait ID --out DIR to fetch its results.")
}

// digest is the identity hash of every authored part: SHA-256 of its JSON.
func digest(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// plan is one entry's submission intent and the identities that freeze it.
type plan struct {
	selected
	intent      string
	root        string
	args        []string
	items       map[string]string // per-submission inputs: destination -> local path
	itemRefs    contract.FileManifest
	inputRefs   contract.FileManifest
	commonRefs  contract.FileManifest
	sharedRefs  contract.FileManifest
	sourceID    string
	cacheSource bool
	defaultKey  bool             // no --key: freeze settles it
	retrySource contract.FileRef // accepted receipt's source bundle, if its local stage was reclaimed
}

func identifyInput(ctx context.Context, root, dest, local string) (contract.FileRef, error) {
	ref, err := identifyFile(ctx, under(root, local))
	if errors.Is(err, errMyceConfig) {
		return contract.FileRef{}, refusal(64, "entry_input_invalid: "+err.Error())
	}
	if err != nil {
		return contract.FileRef{}, refusal(64, "entry_input_invalid: inputs."+dest+": cannot read "+local)
	}
	return ref, nil
}

func newPlan(ctx context.Context, root string, p selected, o contract.Overrides) (*plan, error) {
	if o.Project != nil && (*o.Project == "" || *o.Project != p.Project) {
		return nil, refusal(64, fmt.Sprintf("--project must match the adapter project %q", p.Project))
	}
	if err := checkCredentialArgs(o.Args); err != nil {
		return nil, refusal(64, "entry_invalid: "+err.Error())
	}
	if o.Supersedes != nil {
		p.Supersedes = *o.Supersedes
	}
	if o.Class != nil {
		if *o.Class == "" {
			return nil, refusal(64, "class must not be empty")
		}
		p.Class = *o.Class
		if p.Priority != "" {
			switch p.Class {
			case "production", "deadline", "experiment":
				p.Priority = p.Class
			default:
				p.Priority = ""
			}
		}
	}
	if o.Deadline != nil {
		d, err := time.Parse(time.RFC3339, *o.Deadline)
		if err != nil {
			return nil, refusal(64, "deadline must be RFC3339")
		}
		p.Deadline = &d
	}
	if o.RequireOSReason {
		if err := CheckOSReason(p.EffectiveClass(), p.Deadline != nil, p.WorkerData); err != nil {
			return nil, err
		}
	}
	if p.Native == nil && len(p.Targets) == 0 && production(p.Spec) {
		return nil, refusal(64, "entry_invalid: "+productionTargets)
	}
	if o.OS != "" {
		narrowed, err := narrowTargets(p.Targets, o.OS)
		if errors.Is(err, errTargetSystem) {
			var allowed []string
			for _, t := range p.Targets {
				system := t.OS
				if system == "darwin" {
					system = "macos"
				}
				if t.Arch != "" {
					system += "/" + t.Arch
				}
				allowed = append(allowed, system)
			}
			slices.Sort(allowed)
			return nil, refusal(64, fmt.Sprintf("entry does not declare %s; declared targets: %s", o.OS, strings.Join(slices.Compact(allowed), ", ")))
		}
		if err != nil {
			return nil, refusal(64, err.Error())
		}
		p.Targets = narrowed
	}
	if o.OSReason != "" {
		p.RequirementReasons = maps.Clone(p.RequirementReasons)
		if p.RequirementReasons == nil {
			p.RequirementReasons = map[string]string{}
		}
		field := "target"
		if p.RequirementReasons["targets"] != "" {
			field = "targets"
		}
		if reason := p.RequirementReasons[field]; reason != "" {
			p.RequirementReasons[field] = reason + "; " + o.OSReason
		} else {
			p.RequirementReasons[field] = o.OSReason
		}
	}
	renamed := o.Name != nil && *o.Name != p.Name
	if renamed {
		if strings.TrimSpace(*o.Name) == "" {
			return nil, refusal(64, "--name must not be empty")
		}
		p.Name = *o.Name
	}
	outputCount := len(p.Outputs)
	if len(o.Outputs) > 0 {
		if p.WorkerData == contract.WorkerDataEphemeral {
			return nil, refusal(64, "--output is unavailable for ephemeral entries; the entry owner can declare the file in the adapter")
		}
		p.Outputs = maps.Clone(p.Outputs)
		if p.Outputs == nil {
			p.Outputs = map[string]string{}
		}
		for _, name := range o.Outputs {
			if !outputDeclaration(name) {
				return nil, refusal(64, "--output must be a valid relative file, folder or glob")
			}
			if _, declared := p.Outputs[name]; !declared {
				p.Outputs[name] = "results"
			}
		}
	}
	args := o.Args
	if args == nil {
		args = []string{} // the CLI's parsed arguments: never null
	}
	pl := &plan{root: root, args: args, items: o.Inputs, itemRefs: contract.FileManifest{}}
	for dest, local := range o.Inputs {
		if !inputName(dest) || local == "" {
			return nil, refusal(64, "entry_input_invalid: invalid per-submission input")
		}
		if _, ok := p.Inputs[dest]; ok {
			return nil, refusal(64, "entry_input_invalid: destination overlaps an entry input")
		}
		ref, err := identifyInput(ctx, root, dest, local)
		if err != nil {
			return nil, err
		}
		pl.itemRefs[dest] = ref
	}
	// "Profile" is a field name every existing default key depends on.
	pl.intent = digest(struct {
		Profile string
		Args    []string
	}{string(p.canonical), args})
	if o.OS != "" {
		pl.intent = digest([]any{pl.intent, p.Targets})
	}
	if o.OSReason != "" {
		pl.intent = digest([]string{pl.intent, "os reason", o.OSReason})
	}
	if renamed {
		pl.intent = digest([]string{pl.intent, "name", p.Name})
	}
	if len(p.Outputs) > outputCount {
		pl.intent = digest([]any{pl.intent, p.Outputs})
	}
	if len(p.Reference) != 0 {
		pl.intent = digest(struct {
			Intent       string
			Reference    contract.FileManifest
			VerifiedOnly bool
		}{pl.intent, p.Reference, p.VerifiedOnly})
	}
	if o.Class != nil || o.Deadline != nil {
		pl.intent = digest(struct {
			Intent, Class string
			Deadline      *time.Time
		}{pl.intent, p.Class, p.Deadline})
	}
	if p.Supersedes != "" {
		pl.intent = digest([]string{pl.intent, p.Supersedes})
	}
	if p.discovery != nil && p.discovery.dir != "" {
		pl.intent = digest([]string{pl.intent, inDirectory, p.discovery.dir})
	}
	if p.discovery != nil && p.discovery.suite.git {
		pl.intent = digest([]string{pl.intent, gitCheckoutScript})
	}
	if p.discovery != nil && p.discovery.returns {
		d := p.discovery
		pl.intent = digest([]any{pl.intent, returnScript, returnSizes, ExtraMiB, ShortListLength, d.keep, d.makes, d.outputs})
	}
	// Uploaded lock bytes are intent: an edited lock is a new submission.
	lockErr := attachLock(&p.Environment, root)
	if e := p.Environment; e.Backend == "npm" && e.LockFile != "" && e.Files != nil {
		var validationErr error
		if p.Native == nil && p.Extension == "" && p.ExtensionDigest == "" {
			_, validationErr = env.Variants(p.Spec, nil)
		} else {
			validationErr = contract.ValidationErrors(env.LockFindings(contract.EnvironmentRecipe{
				Backend: e.Backend, LockFile: e.LockFile, Files: e.Files,
			})...)
		}
		lockErr = errors.Join(lockErr, validationErr)
	}
	if lockErr != nil {
		return nil, refusal(64, "entry_input_invalid: "+p.discovery.lockError(lockErr).Error())
	}
	if len(p.Environment.Files) > 0 {
		pl.intent = digest(struct {
			Intent      string
			Environment map[string][]byte
		}{pl.intent, p.Environment.Files})
	}
	if len(pl.itemRefs) > 0 {
		// Local filenames aren't identity: equal bytes elsewhere adopt.
		pl.intent = digest(struct {
			Intent string
			Inputs contract.FileManifest
		}{pl.intent, pl.itemRefs})
	}
	p.Inputs, p.SharedInputs = maps.Clone(p.Inputs), maps.Clone(p.SharedInputs)
	pl.selected = p
	return pl, nil
}

// LockFiles names the files an inline lock freezes, beside the lock.
func LockFiles(backend, lockFile string) ([]string, error) {
	if (backend == "" || backend == "uv") && requirementsAlias(lockFile) {
		return []string{filepath.Base(lockFile)}, nil
	}
	names, err := env.LockFiles(backend, filepath.ToSlash(lockFile))
	if err == nil {
		return names, nil
	}
	switch backend {
	case "pixi":
		return nil, errors.New("pixi requires pixi.lock")
	case "npm":
		return nil, errors.New("npm requires package-lock.json")
	case "", "uv":
		return nil, errors.New("lock_file must be uv.lock, pyproject.toml, pylock.toml, or a Python requirements file")
	}
	return nil, err
}

// attachLock reads a relative inline lock and its companions from the
// project root; an npm lock may bring its Pixi Node layer (both files).
func attachLock(e *contract.Environment, root string) error {
	if e.LockFile == "" || e.Files != nil {
		return nil
	}
	if !filepath.IsLocal(e.LockFile) {
		return errors.New("environment.lock_file must be a relative path inside the project or job directory")
	}
	names, err := LockFiles(e.Backend, e.LockFile)
	if err != nil {
		return err
	}
	project, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer project.Close()
	dir := filepath.Dir(e.LockFile)
	files := map[string][]byte{}
	read := func(n string, optional bool) error {
		b, err := readLockFile(project, filepath.Join(dir, n))
		switch {
		case optional && errors.Is(err, os.ErrNotExist):
			return nil
		case errors.Is(err, os.ErrNotExist):
			action := "restore the file or correct environment.lock_file"
			switch n {
			case "uv.lock":
				action = "run uv lock beside pyproject.toml or correct environment.lock_file"
			case "pixi.lock":
				action = "run pixi lock beside pixi.toml or correct environment.lock_file"
			}
			return fmt.Errorf("missing %s: %s", filepath.Join(dir, n), action)
		}
		if err != nil {
			return fmt.Errorf("environment.lock_file %s: %s: %w", e.LockFile, n, err)
		}
		if (e.Backend == "" || e.Backend == "uv") && (n == "requirements.txt" || requirementsAlias(n)) {
			if err := checkRequirements(e.LockFile, b); err != nil {
				return err
			}
		}
		files[n] = b
		return nil
	}
	var findings []error
	for _, n := range names {
		if err := read(n, false); err != nil {
			findings = append(findings, err)
		}
	}
	if e.Backend == "npm" {
		for _, n := range []string{"pixi.lock", "pixi.toml"} {
			if err := read(n, true); err != nil {
				findings = append(findings, err)
			}
		}
		for _, n := range env.NPMMemberManifests(files) {
			if err := read(n, false); err != nil {
				findings = append(findings, err)
			}
		}
	}
	e.Files = files
	return errors.Join(findings...)
}

func readLockFile(project *os.Root, name string) ([]byte, error) {
	info, err := project.Stat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("expected a regular file")
	}
	f, err := project.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxDocument+1))
	if len(data) > maxDocument {
		return nil, errors.New("exceeds 1 MiB")
	}
	return data, err
}

// identify resolves the source and inputs and derives the default key.
func (pl *plan) identify(ctx context.Context, key string) (string, error) {
	p, root := &pl.selected, pl.root
	var err error
	if p.Source.Git == "HEAD" {
		if p.Source.Git, p.sent, err = worktree(ctx, root, p.Source, production(p.Spec)); err != nil {
			var r *Refusal
			if errors.As(err, &r) {
				return "", refusal(r.Code, "entry_source_invalid: "+r.Message)
			}
			return "", refusal(64, "entry_source_invalid: cannot read the working tree: "+err.Error())
		}
	}
	if p.Source, pl.sourceID, err = identifySource(ctx, root, p.Source); err != nil {
		return "", refusal(64, "entry_source_invalid: "+err.Error())
	}
	pl.inputRefs, pl.commonRefs, pl.sharedRefs = contract.FileManifest{}, contract.FileManifest{}, contract.FileManifest{}
	for dest, local := range p.Inputs {
		if !inputName(dest) {
			return "", refusal(64, "entry_invalid: invalid input name")
		}
		if pl.inputRefs[dest], err = identifyInput(ctx, root, dest, local); err != nil {
			return "", err
		}
		if !strings.HasPrefix(dest, piecePrefix) { // per-piece inputs are not common
			pl.commonRefs[dest] = pl.inputRefs[dest]
		}
	}
	if p.Inputs == nil {
		p.Inputs = map[string]string{}
	}
	for dest, local := range pl.items {
		p.Inputs[dest], pl.inputRefs[dest] = local, pl.itemRefs[dest]
	}
	for name := range pl.inputRefs {
		for parent := filepath.Dir(name); parent != "."; parent = filepath.Dir(parent) {
			if _, ok := pl.inputRefs[parent]; ok {
				return "", refusal(64, "entry_input_invalid: input destinations overlap")
			}
		}
	}
	for name, in := range p.SharedInputs {
		if in.Local == "" {
			continue
		}
		if in.NAS != "" || len(in.Manifest) > 0 {
			return "", refusal(64, "entry_input_invalid: local shared input cannot also use NAS")
		}
		ref, err := identifyFile(ctx, under(root, in.Local))
		switch {
		case err != nil:
			return "", refusal(64, "entry_input_invalid: cannot identify shared input")
		case in.SHA256 != "" && in.SHA256 != ref.SHA256:
			return "", refusal(64, "entry_input_invalid: shared input "+name+": sha256 differs")
		case in.SizeBytes != 0 && in.SizeBytes != ref.SizeBytes:
			return "", refusal(64, "entry_input_invalid: shared input "+name+": size differs")
		}
		in.SHA256, in.SizeBytes = ref.SHA256, ref.SizeBytes
		p.SharedInputs[name], pl.sharedRefs[name] = in, ref
	}
	if key != "" {
		return key, nil
	}
	pl.defaultKey = true
	// "profile-" is historical; existing default keys depend on it.
	key = "profile-" + digest(struct {
		Intent, Source string
		Inputs         contract.FileManifest
	}{pl.intent, pl.sourceID, pl.inputRefs})
	if len(p.SharedInputs) > 0 {
		key = "profile-" + digest(struct {
			Base   string
			Shared map[string]contract.SharedInput
		}{key, p.SharedInputs})
	}
	return key, nil
}

// frozen is the wire spec and the files in the stage it names.
type frozen struct {
	spec      contract.Spec
	uploads   map[string]string // upload name -> file in the stage
	extension *contract.Extension
}

// The shared source lock grants permission to refresh the cache.
func (pl *plan) checkedSource(ctx context.Context, stage string, s *contract.Spec) (contract.FileManifest, error) {
	p, root := pl.selected, pl.root
	var cache string
	var release func()
	if pl.cacheSource && p.Source.Git != "" {
		cache, release = pl.lockSource(ctx, stage)
		if release != nil {
			defer release()
		}
	}
	source, names, changed, err := pl.writeSource(ctx, stage, cache)
	if errors.Is(err, errMyceConfig) {
		return nil, refusal(64, "entry_source_invalid: "+err.Error())
	}
	if errors.Is(err, errInputOverlap) {
		return nil, refusal(64, "portable command: "+errInputOverlap.Error())
	}
	if err != nil {
		return nil, refusal(64, "entry_source_invalid: cannot snapshot declared source")
	}
	if p.Source.emptySnapshot && source[contract.SourceBundle] != pl.retrySource {
		return nil, refusal(64, "entry_source_invalid: snapshot is empty")
	}
	if _, after, err := identifySource(ctx, root, p.Source); err != nil || after != pl.sourceID {
		return nil, refusal(65, "entry_source_changed: source changed while freezing")
	}

	if p.discovery != nil {
		if err := pl.inspect(ctx, s, stage, source, names); err != nil {
			return nil, refusal(64, "portable command: "+err.Error())
		}
	} else if err := pl.checkSource(stage, source); err != nil {
		return nil, err
	} else if err := pl.checkScriptInput(names); err != nil {
		return nil, err
	}
	if release != nil {
		rememberSource(stage, cache, len(source), changed)
	}
	return source, nil
}

// A saved entry uses worker paths as written. Check a direct Python launch
// when a caller supplied the script under a different destination. An
// accepted receipt can rebuild its upload to recover the original job.
func (pl *plan) checkScriptInput(files map[string]bool) error {
	s := pl.selected.Spec
	cmd := s.Run.Command
	if pl.retrySource != (contract.FileRef{}) || len(pl.items) == 0 || len(cmd) < 2 || pl.Native != nil ||
		s.Execution != nil || len(s.Run.Sidecars) != 0 || s.After != nil || s.FanOut != nil ||
		s.Resumable || s.WorkerData != "" || len(s.SharedInputs) != 0 || len(s.ModelSnapshots) != 0 {
		return nil
	}
	family, _ := commandRuntime(cmd[0])
	if family != "python" || strings.HasPrefix(cmd[1], "-") || !strings.HasSuffix(cmd[1], ".py") || path.IsAbs(cmd[1]) {
		return nil
	}
	script := path.Join(s.Run.Workdir, cmd[1])
	if !inputName(script) {
		return nil
	}
	base := path.Base(script)
	var dest string
	for name := range pl.items {
		if path.Base(name) == base {
			if dest != "" {
				return nil // more than one supplied script could match
			}
			dest = name
		}
	}
	if dest == "" {
		return nil
	}
	for name := range s.Inputs {
		if strings.EqualFold(name, script) {
			return nil
		}
	}
	scriptFold := strings.ToLower(script)
	for name := range files {
		if strings.EqualFold(name, script) || strings.HasPrefix(scriptFold, strings.ToLower(name)+"/") {
			return nil // a file or source link may already supply the script
		}
	}
	return refusal(64, fmt.Sprintf("entry_input_invalid: the command reads %q, but --input stages the script at %q. Use %q as the --input destination",
		script, dest, script))
}

// freeze writes the verified upload bytes into stage and lowers the wire spec.
func (pl *plan) freeze(ctx context.Context, stage, key string) (frozen, error) {
	p, root := pl.selected, pl.root
	s := p.Spec
	source, err := pl.checkedSource(ctx, stage, &s)
	if err != nil {
		return frozen{}, err
	}
	s.SharedInputs = maps.Clone(s.SharedInputs)
	s.AuthoringOrigin = "adapter"
	s.RequireTarget = p.Native == nil
	s.Files = source
	out := frozen{uploads: map[string]string{}}
	for name := range source {
		out.uploads["files/"+name] = stagedSource + strings.TrimPrefix(name, contract.SourceBundle)
	}
	for dest, local := range p.Inputs {
		if !portable(dest) || contract.SourcePart(dest) {
			return frozen{}, refusal(64, "entry_invalid: invalid input name")
		}
		name := "input-" + digest(dest)
		if err := pl.copyIn(ctx, under(root, local), filepath.Join(stage, name), pl.inputRefs[dest], "input"); err != nil {
			return frozen{}, err
		}
		out.uploads["files/"+dest], s.Files[dest] = name, pl.inputRefs[dest]
	}
	for name, in := range p.SharedInputs {
		if in.Local == "" {
			continue
		}
		file := "shared-" + digest(name)
		if err := pl.copyIn(ctx, under(root, in.Local), filepath.Join(stage, file), pl.sharedRefs[name], "shared input"); err != nil {
			return frozen{}, err
		}
		in.Local = ""
		s.SharedInputs[name], out.uploads["shared/"+name] = in, file
	}
	if p.Native != nil {
		x, err := freezeExtension(*p.Native, stage, source)
		if err != nil {
			return frozen{}, refusal(64, "adapter_invalid: "+err.Error())
		}
		s.Extension, s.ExtensionDigest, out.extension = x.Name+"@"+x.Version, x.Digest, x
	}
	if p.Native == nil {
		s.ProfileMemory = pl.profileMemory(s)
	}
	s.Inputs = nil
	s.PrepareSource = true
	switch {
	case p.Native != nil:
		s.Args = append(slices.Clone(s.Args), pl.args...)
		s.Run = contract.RunSpec{}
	case s.Execution != nil:
		e := *s.Execution
		e.Main.Command = checkedCommand(append(slices.Clone(e.Main.Command), pl.args...), p.Check)
		s.Execution = &e
	default:
		s.Run.Command = checkedCommand(append(slices.Clone(s.Run.Command), pl.args...), p.Check)
	}
	if _, inParts := source[contract.FirstSourcePart]; pl.defaultKey && inParts {
		// The spec names the parts, and another version may cut them
		// differently. The key then differs too, so that repeating a command
		// after an update runs it instead of conflicting with the earlier job.
		key = "profile-" + digest([]string{key, source[contract.SourceBundle].SHA256})
	}
	s.SubmissionKey = key
	normalizeRequirements(&s.Environment)
	submittedJob(&s)
	out.spec = s
	return out, nil
}

// profileMemory preserves the JSON layout older clients hashed so a keyed
// submission can be repeated across a version change in either direction.
func (pl *plan) profileMemory(s contract.Spec) string {
	type profileRun struct {
		MemoryGB float64 `json:"memory_gb,omitempty"`
		contract.RunSpec
	}
	fp := digest(struct {
		Run    profileRun
		Check  []string
		Inputs contract.FileManifest
		Class  string
	}{profileRun{s.Run.MemoryGB, s.Run}, pl.Check, pl.commonRefs, pl.MemoryClass})
	if len(s.SharedInputs) > 0 {
		fp = digest(struct {
			Base   string
			Shared map[string]contract.SharedInput
		}{fp, s.SharedInputs})
	}
	if s.Execution != nil {
		fp = digest(struct {
			Base      string
			Execution *contract.ExecutionSpec
		}{fp, s.Execution})
	}
	if pl.MemoryClass == "per_item" {
		fp = digest(struct {
			Base   string
			Args   []string
			Inputs contract.FileManifest
		}{fp, pl.args, pl.itemRefs})
	}
	return fp
}

func (pl *plan) copyIn(ctx context.Context, src, dest string, ref contract.FileRef, label string) error {
	err := copyVerified(ctx, src, dest, ref)
	if errors.Is(err, errChanged) {
		return refusal(65, "entry_input_changed: "+label+" changed while freezing")
	}
	return err
}

// freezeExtension turns a variant entry and its frozen source into an
// immutable extension: the source files (at most 1 MiB) plus extension.yaml,
// with a version suffix from the recipe and files so an edited entry
// registers a new version. Its digest is the SHA-256 of the files' JSON.
func freezeExtension(x contract.Extension, stage string, source contract.FileManifest) (*contract.Extension, error) {
	f, done, err := openSource(stage, source)
	if err != nil {
		return nil, err
	}
	defer done()
	files := map[string][]byte{}
	tr := tar.NewReader(f)
	total := 0
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if h.Typeflag == tar.TypeXGlobalHeader || h.Name == "extension.yaml" || h.Name == ".mycelium/adapter.yaml" {
			continue
		}
		if h.Typeflag != tar.TypeReg {
			return nil, errors.New("native description sources require regular files")
		}
		if total += int(h.Size); total > maxDocument {
			return nil, errors.New("native source exceeds the 1 MiB bundle limit; select its small description closure and use assets for large inputs")
		}
		if files[h.Name], err = io.ReadAll(tr); err != nil {
			return nil, err
		}
	}
	recipe, err := extensionYAML(x)
	if err != nil {
		return nil, err
	}
	label := x.Version
	if len(label) > 47 {
		label = label[:47]
	}
	x.Version = label + "-" + digest(struct {
		Recipe string
		Files  map[string][]byte
	}{string(recipe), files})[:16]
	if files["extension.yaml"], err = extensionYAML(x); err != nil {
		return nil, err
	}
	x.Files, x.Digest = files, digest(files)
	return &x, nil
}

// ---- Receipts ------------------------------------------------------------

// receipt is .mycelium/receipts/DIGEST/receipt.json, the r6.77 form: a
// repeat finds it by (project, key) and resumes without refreezing.
type receipt struct {
	PieceHolds []contract.PieceHold `json:"piece_holds,omitempty"`
	Hold       *contract.Hold       `json:"hold,omitempty"`

	reusedStage       bool              // read from disk, possibly frozen by an older client
	dir               string            // where it is kept
	root              string            // checkout or loose folder to receive this job’s files
	asked             time.Time         // when this checkout last sent the command
	PathDiagnostic    json.RawMessage   `json:"path_diagnostic,omitempty"`
	ImportFailure     json.RawMessage   `json:"input_import_failure,omitempty"`
	SubmitUnconfirmed string            `json:"submission_unconfirmed,omitempty"`
	SubmissionReused  bool              `json:"submission_reused"`
	Nonce             string            `json:"nonce"`
	Key               string            `json:"key"`
	Project           string            `json:"project"`
	Intent            string            `json:"intent"`
	Fingerprint       string            `json:"fingerprint,omitempty"`
	JobID             string            `json:"job_id,omitempty"`
	Status            string            `json:"status"`
	FilesExpired      bool              `json:"files_expired,omitempty"`
	RefusalCode       string            `json:"refusal_code,omitempty"`
	RefusalReason     string            `json:"refusal_reason,omitempty"`
	ResultReference   json.RawMessage   `json:"result_reference,omitempty"`
	Source            *Sent             `json:"source,omitempty"`
	Spec              contract.Spec     `json:"spec"`
	Uploads           map[string]string `json:"uploads"`
}

func readJSON(p string, v any) error {
	b, err := os.ReadFile(p)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

// writeJSON replaces p atomically and durably.
func writeJSON(p string, v any) error {
	return writeJSONAt(p, v, time.Time{})
}

// writeJSONAt keeps an existing file's ordering timestamp when it is rewritten.
func writeJSONAt(p string, v any, modified time.Time) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return localfs.PublishTemp(p, ".receipt-", func(f *os.File) error {
		if _, err := f.Write(append(b, '\n')); err != nil {
			return err
		}
		if !modified.IsZero() {
			if err := os.Chtimes(f.Name(), modified, modified); err != nil {
				return err
			}
		}
		return f.Sync()
	}, localfs.RenameDurable)
}

// RecordJob persists queue acceptance before reclaiming the frozen files.
// A late acknowledgement cannot replace another job for this frozen key.
func RecordJob(receiptPath string, job contract.Job) error {
	if job.ID == "" {
		return errors.New("submission acknowledgement is missing a job ID")
	}
	unlock, err := lockCheckout(context.Background(), filepath.Join(filepath.Dir(filepath.Dir(receiptPath)), "submit.lock"), nil, "", "")
	if err != nil {
		return err
	}
	defer unlock()
	var r receipt
	if err := readJSON(receiptPath, &r); err != nil {
		return err
	}
	if r.JobID != "" {
		if r.JobID != job.ID {
			return errors.New("submission_key_conflict: queue acknowledged different jobs for the same key")
		}
		return nil
	}
	r.JobID, r.Status, r.FilesExpired = job.ID, string(job.State), job.FilesExpired
	r.Hold = job.Hold
	r.PieceHolds = job.PieceHolds
	r.SubmitUnconfirmed, r.RefusalCode, r.RefusalReason = "", "", ""
	info, err := os.Stat(receiptPath)
	if err != nil {
		return err
	}
	// Landing orders requests by this timestamp. Acknowledging a request
	// must not make it newer than a request prepared after it.
	if err := writeJSONAt(receiptPath, r, info.ModTime()); err != nil {
		return err
	}
	return removeStagedFiles(filepath.Dir(receiptPath), r.Uploads)
}

// The checkout lock prevents a new uploader joining while we check.
func uploading(dir string) bool {
	f, err := os.OpenFile(filepath.Join(dir, "upload.lock"), os.O_RDWR, 0)
	if err != nil {
		return !os.IsNotExist(err)
	}
	err = localfs.TryLock(f)
	f.Close()
	if err != nil {
		return true
	}
	// The checkout lock excludes new pins until this inode is gone.
	os.Remove(f.Name())
	return false
}

func removeStagedFiles(dir string, uploads map[string]string) error {
	if uploading(dir) {
		return nil
	}
	var result error
	remove := func(file string) {
		path := filepath.Join(dir, file)
		info, err := os.Lstat(path)
		if err == nil && info.Mode().IsRegular() {
			err = os.Remove(path)
		}
		if err != nil && !os.IsNotExist(err) {
			result = errors.Join(result, err)
		}
	}
	// Older accepted receipts can omit the upload map.
	remove(stagedSource)
	remove("extension.json")
	for _, file := range uploads {
		if filepath.Base(file) == file && (strings.HasPrefix(file, stagedSource+".") || strings.HasPrefix(file, "input-") || strings.HasPrefix(file, "shared-")) {
			remove(file)
		}
	}
	return result
}

// CleanupReceipts reclaims abandoned private freezes and accepted
// staging. The directory scan does not block checkout receipt updates.
func CleanupReceipts() error {
	dir := filepath.Join(".mycelium", "receipts")
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	lockPath := filepath.Join(dir, "submit.lock")
	var result error
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() {
			continue
		}
		private := strings.HasPrefix(name, ".freeze-") || strings.HasPrefix(name, ".prepare-")
		if !private {
			if len(name) != sha256.Size*2 {
				continue
			}
			if _, err := hex.DecodeString(name); err != nil {
				continue
			}
		}
		f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return errors.Join(result, err)
		}
		if err := localfs.TryLock(f); err != nil {
			f.Close()
			if localfs.LockBusy(err) {
				return result // retry on a later invocation
			}
			return errors.Join(result, err)
		}
		stage := filepath.Join(dir, name)
		if private {
			idle, err := abandonedFreeze(stage)
			f.Close()
			if err == nil && idle {
				err = os.RemoveAll(stage)
			}
			result = errors.Join(result, err)
			continue
		}
		path := filepath.Join(stage, "receipt.json")
		info, err := os.Lstat(path)
		if err == nil && info.Mode().IsRegular() {
			// Older receipts may have different spec fields.
			var ack struct {
				JobID   string            `json:"job_id"`
				Uploads map[string]string `json:"uploads"`
			}
			if readJSON(path, &ack) == nil && ack.JobID != "" {
				result = errors.Join(result, removeStagedFiles(stage, ack.Uploads))
			}
		}
		f.Close()
	}
	return result
}

func abandonedFreeze(stage string) (bool, error) {
	guard, err := os.OpenFile(filepath.Join(stage, "prepare.lock"), os.O_RDWR, 0)
	if os.IsNotExist(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	defer guard.Close()
	if err := localfs.TryLock(guard); err != nil {
		if localfs.LockBusy(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

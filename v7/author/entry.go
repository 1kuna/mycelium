package author

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/localfs"
)

// readEntry reads the adapter (default .mycelium/adapter.yaml under the
// working directory, which is the project root) and selects one entry.
func readEntry(ctx context.Context, adapterPath, name string, narrow *string) (selected, string, error) {
	return readObservedEntry(ctx, adapterPath, name, narrow, nil)
}

func readObservedEntry(ctx context.Context, adapterPath, name string, narrow *string, observe func(string, string, []byte)) (selected, string, error) {
	if adapterPath == "" {
		adapterPath = filepath.Join(".mycelium", "adapter.yaml")
	}
	data, err := readDocument(adapterPath)
	if errors.Is(err, errDocumentTooLarge) {
		return selected{}, "", refusal(64, "adapter_invalid: "+err.Error())
	}
	if err != nil {
		return selected{}, "", refusal(64, "adapter_invalid: cannot read adapter")
	}
	p, root, err := decodeEntry(ctx, data, adapterPath, name, narrow)
	if err == nil && observe != nil {
		observe(p.githubStatus, adapterPath, data)
	}
	return p, root, err
}

func decodeEntry(ctx context.Context, data []byte, adapterPath, name string, narrow *string) (selected, string, error) {
	root, err := os.Getwd()
	if err != nil {
		return selected{}, "", err
	}
	abs, err := filepath.Abs(adapterPath)
	if err != nil {
		return selected{}, "", err
	}
	a, err := decodeAdapter(data)
	if err != nil {
		return selected{}, "", refusal(64, "adapter_invalid: "+err.Error())
	}
	platform := ""
	if narrow != nil {
		platform = *narrow
	}
	p, err := a.selectEntry(name, platform)
	if err != nil {
		var pe *PlatformError
		if errors.As(err, &pe) {
			return selected{}, "", refusal(64, err.Error())
		}
		return selected{}, "", refusal(64, "adapter_invalid: "+err.Error())
	}
	// The adapter file is authoring, never part of the source it describes.
	if rel, err := filepath.Rel(root, abs); err == nil && portable(rel) {
		p.Source.AdapterFile = rel
	}
	if top := checkoutRoot(ctx); top != "" {
		settings, err := checkoutAdapter(top)
		if err != nil {
			return selected{}, "", err
		}
		p.Source.trackedOnly = p.Source.trackedOnly || settings.TrackedOnly
	}
	return p, root, nil
}

// BlockedRetry carries the identity of a pending submission but no paths
// to upload. Its original reply may have been lost.
type BlockedRetry struct {
	error
	Spec        contract.Spec
	Receipt     string
	Fingerprint string
}

func (e *BlockedRetry) Unwrap() error { return e.error }

// LockEntry freezes source and inputs privately, then adopts or publishes
// a receipt under the checkout lock. The upload pin protects those bytes
// until the caller finishes, independently of later submissions.
func LockEntry(ctx context.Context, adapterPath, entry string, o contract.Overrides) (contract.Submission, func(), error) {
	return LockEntryObserved(ctx, adapterPath, entry, o, nil)
}

// LockEntryObserved lets the client inspect the selected adapter bytes.
func LockEntryObserved(ctx context.Context, adapterPath, entry string, o contract.Overrides, observe func(string, string, []byte)) (contract.Submission, func(), error) {
	p, root, err := readObservedEntry(ctx, adapterPath, entry, o.Platform, observe)
	if err != nil {
		return contract.Submission{}, nil, err
	}
	if err := supplyTools(ctx, &p.Spec, root); err != nil {
		return contract.Submission{}, nil, refusal(64, err.Error())
	}
	return lockSelected(ctx, root, p, o, nil)
}

// PreviewEntry applies the same per-run arguments and inputs without
// publishing a receipt or pinning the source for upload.
func PreviewEntry(ctx context.Context, adapterPath, entry string, o contract.Overrides) (contract.Submission, error) {
	p, root, err := readEntry(ctx, adapterPath, entry, o.Platform)
	if err != nil {
		return contract.Submission{}, err
	}
	if err := supplyTools(ctx, &p.Spec, root); err != nil {
		return contract.Submission{}, refusal(64, err.Error())
	}
	return preview(ctx, root, p, o)
}

// InCheckout reports that the working directory is inside a Git checkout.
func InCheckout(ctx context.Context) bool {
	return checkoutRoot(ctx) != ""
}

type PortableOptions struct {
	References       map[string]string
	VerifiedOnly     bool
	Resumable        bool
	Qualify          bool
	BeforePublish    func(contract.Submission) error
	ReportNamed      func(total string, names []string)
	CheckProject     func(string, []FileOwner) error
	Command, Outputs []string
	Trials           []string // run Command once for each of these values
	Files            []string // local files and folders to send, by path
	Return           bool     // bring back the files the command writes
	Name             string   // job label, or empty for "command"
	Lock             string   // a checkout-relative lock file, "none", or empty to detect
	Project, GPU     string
	Needs            RunNeeds
	OS               string // macos or linux, with an optional /ARCH
	CPU              int
	Resolve          bool
	Discovery        *Discovery
}

// Portable freezes an ordinary command as an in-memory project entry.
// Never widen a project's declared source or ignore its placement policy.
func Portable(ctx context.Context, cmd PortableOptions, o contract.Overrides) (contract.Submission, func(), error) {
	command := cmd.Command
	variables, command, err := leadingVariables(command)
	if err != nil {
		return contract.Submission{}, nil, refusal(64, "portable command: "+err.Error())
	}
	if len(command) == 0 {
		return contract.Submission{}, nil, refusal(64, "--portable requires a command")
	}
	if cmd.Resumable && len(cmd.References) != 0 {
		return contract.Submission{}, nil, refusal(64, "--reference needs a fresh run on each target. Use a separate non-resumable fixture for comparison")
	}
	cwd, err := os.Getwd()
	if err != nil {
		return contract.Submission{}, nil, err
	}
	cwd, err = filepath.EvalSymlinks(cwd)
	if err != nil {
		return contract.Submission{}, nil, err
	}
	root, dir, empty := checkoutRoot(ctx), "", ""
	if root == "" {
		if o.Class != nil && *o.Class == "production" || !slices.ContainsFunc(command, LocalFile) {
			return contract.Submission{}, nil, refusal(64, "a project command needs a Git checkout or a local script. For an empty folder use myce run --portable=false -- COMMAND")
		}
		root, err = emptyTree(ctx)
		if err != nil {
			return contract.Submission{}, nil, err
		}
		defer os.RemoveAll(root)
		empty = root
	} else if cwd != root {
		rel, err := filepath.Rel(root, cwd)
		if err != nil || !filepath.IsLocal(rel) {
			return contract.Submission{}, nil, refusal(64, "cannot locate this folder inside its checkout")
		}
		dir = filepath.ToSlash(rel)
	}
	original := command
	command = scriptCommand(command)
	inferred := len(original) < len(command)
	local := root
	if empty != "" {
		local = cwd
	}
	project, filed, hints, err := commandProject(local, empty != "")
	if err != nil {
		return contract.Submission{}, nil, err
	}
	cmd.Project = cmp.Or(cmd.Project, project)
	if cmd.Project != project {
		filed = ""
	}
	o.Inputs = maps.Clone(o.Inputs)
	if err := CheckCredentialArgs(slices.Concat(command, cmd.Trials)); err != nil {
		return contract.Submission{}, nil, refusal(64, "portable command: "+err.Error())
	}
	production := o.Class != nil && *o.Class == "production"
	var trackedOnly bool
	if empty == "" {
		settings, err := checkoutAdapter(root)
		if err != nil {
			return contract.Submission{}, nil, err
		}
		trackedOnly = settings.TrackedOnly
	}
	tree, sent, err := worktree(ctx, root, source{trackedOnly: trackedOnly}, production)
	var refused *Refusal
	if errors.As(err, &refused) {
		return contract.Submission{}, nil, err
	}
	if err != nil {
		return contract.Submission{}, nil, refusal(64, "portable command: cannot read the working tree: "+err.Error())
	}
	commands := [][]string{command}
	if len(cmd.Trials) > 0 {
		commands = trialCommands(root, command, cmd.Trials)
	}
	if empty == "" && inferred && !trackedOnly {
		file := under(cwd, original[0])
		if rel, err := filepath.Rel(root, file); err == nil && filepath.IsLocal(rel) && git(ctx, root, "check-ignore", "-q", "--", rel).Run() == nil {
			return contract.Submission{}, nil, refusal(64, fmt.Sprintf("nothing sent. Git ignores %q. Check with git check-ignore -v -- %q", original[0], original[0]))
		}
	}
	names, err := nameFiles(ctx, local, tree, commands, variables, o.Inputs, cmd.Files, production, dir, empty, trackedOnly)
	// Check ownership before giving import advice as well as before staging.
	if names != nil && cmd.CheckProject != nil {
		owners := []FileOwner{{Root: local, Project: project, Hints: hints}}
		for _, dir := range slices.Sorted(maps.Keys(names.projects)) {
			owners = append(owners, names.projects[dir])
		}
		if check := cmd.CheckProject(cmd.Project, owners); check != nil {
			return contract.Submission{}, nil, check
		}
	}
	if err != nil {
		return contract.Submission{}, nil, refusal(64, "portable command: "+err.Error())
	}
	command, o.Inputs = commands[0], names.inputs
	var pieces []piece
	if len(cmd.Trials) > 0 {
		if pieces, err = trialPieces(commands, cmd.Trials); err != nil {
			return contract.Submission{}, nil, refusal(64, "portable command: "+err.Error())
		}
	}
	program := command[0]
	if dir != "" && strings.Contains(program, "/") {
		program = "./" + path.Join(dir, program)
	}
	tool := commandTool(ctx, root, tree, program)
	_, python := commandRuntime(path.Base(tool))
	lock, unused := cmd.Lock, []string(nil)
	if lock != "" && lock != "none" && (!inputName(lock) || filepath.ToSlash(filepath.Clean(lock)) != lock || names.link(lock) != lock) {
		return contract.Submission{}, nil, refusal(64, "--lock needs a clean path inside the checkout without links")
	}
	if lock == "" {
		if lock, unused, err = commandLock(ctx, root, tree, tool); err != nil {
			return contract.Submission{}, nil, refusal(64, "portable command: "+err.Error())
		}
	}
	if cmd.Discovery == nil {
		cmd.Discovery = &Discovery{}
	}
	var requirements entry
	if err := cmd.applyNeeds(&requirements); err != nil {
		return contract.Submission{}, nil, refusal(64, "portable command: "+err.Error())
	}
	suite, err := suiteEnvironment(ctx, root, tree, command, names.inputs, cmd.Lock, lock, cmd.OS, requirements.Needs.Tools...)
	if err != nil {
		return contract.Submission{}, nil, refusal(64, "portable command: "+err.Error())
	}
	// A loose script cannot rely on a launcher installed on the worker.
	// When there is no local version to copy, ask the existing solver.
	if (inferred || empty != "") && (tool == "node" || tool == "uv") && suite.lock == "" && suite.environment.LockFile == "" {
		pkg := packages[tool]
		version := "*"
		if tool == "node" && strings.HasSuffix(original[0], ".ts") {
			version = ">=22.18"
		}
		if err := suite.solve(ctx, map[string]string{pkg: version}, []string{"linux-64", "linux-aarch64", "osx-arm64"}, nil); err != nil {
			return contract.Submission{}, nil, refusal(64, fmt.Sprintf("nothing sent. Could not supply %s. Check with pixi search %s", tool, pkg))
		}
		suite.note = ""
	}
	command, lock = suite.command, suite.lock
	const without = ", or add --lock none before -- to use the worker's own tools"
	e, _, err := discoverCommand(root, InitOptions{Command: command, Outputs: cmd.Outputs,
		Lock: cmp.Or(lock, "none"), Python: python, Resumable: cmd.Resumable})
	if err != nil {
		reason := strings.TrimPrefix(err.Error(), "init: ")
		if cmd.Lock == "" && lock != "" {
			reason += without
		}
		return contract.Submission{}, nil, refusal(64, "portable command: "+reason)
	}
	e.Run.Env, e.Pieces = variables, pieces
	e.Needs, e.Disk = requirements.Needs, requirements.Disk
	if suite.environment.LockFile != "" {
		e.Environment = suite.environment
	}
	// Plain production has no extension parity gate. Keep the explicit OS
	// requirement for named manifests that did not previously supply targets.
	if production && cmd.OS == "" && suite.namedPlatforms {
		return contract.Submission{}, nil, refusal(64, "entry_invalid: "+productionTargets)
	}
	if e.Targets, err = narrowTargets(suite.targets, cmd.OS); err != nil {
		return contract.Submission{}, nil, refusal(64, err.Error())
	}
	if err := e.FoldAuthoredAdvanced(); err != nil {
		return contract.Submission{}, nil, refusal(64, err.Error())
	}
	if !production && suite.supplies("go") {
		e.defaultGoFlags(ctx, root, tree, o.Inputs)
	}
	cmd.Discovery.dir, cmd.Discovery.loose = dir, empty != ""
	if dir != "" && !names.folders[dir] {
		names.makes[dir] = true
	}
	cmd.Discovery.tool, cmd.Discovery.suite = tool, suite
	cmd.Discovery.Observed.Sent = *sent
	sent.Homes = names.homes()
	var namedTotal string
	if len(names.sent) > 0 {
		cmd.Discovery.Named, namedTotal = names.reportNamed()
	}
	if len(pieces) > 0 {
		cmd.Discovery.trial = pieces[0].Args
	}
	if cmd.Return {
		cmd.Discovery.returns, cmd.Discovery.keep = true, names.places(cmd.Outputs)
		cmd.Discovery.outputs = names.protected(cmd.Outputs)
		cmd.Discovery.makes = slices.Sorted(maps.Keys(names.makes))
		if e.Outputs == nil {
			e.Outputs = map[string]string{}
		}
		e.Outputs[WrittenFiles] = "results"
		e.KeepOnFailure = append(e.KeepOnFailure, contract.KeepFile{Path: WrittenFiles})
	}
	cmd.Discovery.Notes = names.notes
	if cmd.OS == "" && len(suite.targets) != 0 {
		cmd.Discovery.Notes = append(cmd.Discovery.Notes, "Mycelium inferred these targets from the Pixi tool environment.")
	}
	if len(sent.unstaged) > 0 {
		cmd.Discovery.Notes = append(cmd.Discovery.Notes, names.unstagedNote(sent.unstaged))
	}
	if sent.credentialNote != "" {
		cmd.Discovery.Notes = append(cmd.Discovery.Notes, sent.credentialNote)
	}
	if e.pythonDefault {
		cmd.Discovery.Notes = append(cmd.Discovery.Notes, defaultPythonNote)
	}
	if empty == "" && (dir != "" || inferred) && !sent.Uncommitted() {
		cmd.Discovery.Notes = append(cmd.Discovery.Notes, "Sending checkout at "+sent.Base[:min(12, len(sent.Base))])
	}
	cmd.Discovery.Inferred.Supplied = suite.supplied
	if filed != "" {
		cmd.Discovery.Notes = append(cmd.Discovery.Notes, filed)
	}
	if suite.note != "" {
		cmd.Discovery.Notes = append(cmd.Discovery.Notes, suite.note)
	}
	cmd.Discovery.detectedLock = ""
	if cmd.Lock == "" {
		cmd.Discovery.detectedLock = e.Environment.LockFile
	}
	cmd.Discovery.Observed.UnusedLocks = unused
	if cmd.VerifiedOnly && len(cmd.References) == 0 {
		return contract.Submission{}, nil, refusal(64, "--verified requires --reference OUTPUT=FILE")
	}
	if len(cmd.References) > 0 {
		e.Reference, e.VerifiedOnly = contract.FileManifest{}, cmd.VerifiedOnly
		if e.Outputs == nil {
			e.Outputs = map[string]string{}
		}
		for dest, file := range cmd.References {
			if !inputName(dest) || strings.ContainsAny(dest, "*?[") || holdsCredential(filepath.ToSlash(file), under(root, file)) {
				return contract.Submission{}, nil, refusal(64, "--reference requires a single result name and a local reference file")
			}
			local := under(root, file)
			if err := cmd.Discovery.keepLocal(root, local, dest, o.Inputs); err != nil {
				return contract.Submission{}, nil, refusal(64, "--reference: "+err.Error())
			}
			ref, err := identifyFile(ctx, local)
			if err != nil {
				return contract.Submission{}, nil, refusal(64, "--reference: cannot read the reference for "+dest)
			}
			e.Reference[dest], e.Outputs[dest] = ref, "results"
		}
	}
	if lock := e.Environment.LockFile; lock != "" && e.Environment.Files == nil {
		files, err := LockFiles(e.Environment.Backend, lock)
		if err != nil {
			return contract.Submission{}, nil, err
		}
		for i, file := range files {
			files[i] = path.Join(path.Dir(filepath.ToSlash(lock)), file)
		}
		if e.Environment.Backend == "npm" {
			for _, file := range []string{"pixi.lock", "pixi.toml"} {
				file = path.Join(path.Dir(lock), file)
				if _, err := os.Lstat(filepath.Join(root, file)); !errors.Is(err, os.ErrNotExist) {
					files = append(files, file)
				}
			}
		}
		for _, name := range files {
			info, err := os.Lstat(filepath.Join(root, name))
			if err != nil || !info.Mode().IsRegular() {
				return contract.Submission{}, nil, refusal(64, "portable command: expected a regular file for "+name+without)
			}
		}
		out, err := git(ctx, root, append([]string{"--literal-pathspecs", "ls-tree", "-z", "--name-only", tree, "--"}, files...)...).Output()
		if err != nil || strings.Count(string(out), "\x00") != len(files) {
			return contract.Submission{}, nil, refusal(64, "portable command: the Git snapshot must include "+strings.Join(files, " and ")+". Track any missing files"+without)
		}
	}
	if e.Environment.Backend == "npm" && suite.generated != nil {
		if err := attachLock(&e.Environment, root); err != nil {
			return contract.Submission{}, nil, refusal(64, "portable command: "+err.Error()+without)
		}
		maps.Copy(e.Environment.Files, suite.generated)
	}
	bareCommand := !strings.ContainsAny(command[0], "/\\")
	var inferredTools []string
	var requiresXcode bool
	// A caller-supplied PATH can point inside the job and supersede the
	// worker's inventory. Only infer native tools under the normal PATH.
	// Fan-out children inherit the parent hints. A piece may reach a
	// different command, so do not infer hints for the whole batch.
	if !o.NoToolHints && len(commands) == 1 && e.Run.Env["PATH"] == "" && len(cmd.References) == 0 && !cmd.Qualify {
		inferredTools, requiresXcode = names.hostTools(tree, commands[0])
	}
	if bareCommand || len(e.Needs.Tools) != 0 || len(inferredTools) != 0 {
		locked := e.Environment
		if err := attachLock(&locked, root); err != nil {
			return contract.Submission{}, nil, refusal(64, "portable command: "+err.Error()+without)
		}
		var workerTools []string
		e.Needs.Tools = slices.DeleteFunc(e.Needs.Tools, func(tool string) bool {
			if suite.supplies(tool) || lockedTool(locked, tool, e.Targets) {
				return true
			}
			if packages[tool] != "" {
				workerTools = append(workerTools, tool)
			}
			return false
		})
		if len(workerTools) != 0 {
			missing := strings.Join(workerTools, ", ")
			note := "could not supply " + missing
			if locked.LockFile != "" && suite.generated == nil {
				note = locked.LockFile + " does not supply " + missing
			}
			cmd.Discovery.Notes = append(cmd.Discovery.Notes, note+", so the job needs these tools on the worker")
		}
		if bareCommand && !suite.supplies(command[0]) && !provided(locked, command[0], e.Targets) {
			requireTool(&e.Spec, command[0])
			if command[0] == "xcrun" {
				switch xcrunTool(command[1:]) {
				case "simctl":
					// Command Line Tools also ship xcrun, but lack simctl.
					requireTool(&e.Spec, "xcodebuild")
				case "metal", "metallib":
					if e.Run.Env["DEVELOPER_DIR"] == "" {
						requireTool(&e.Spec, "metal")
					}
				}
			}
		}
		for _, tool := range inferredTools {
			kind := path.Base(locked.LockFile)
			if suite.supplies(tool) || lockedTool(locked, tool, e.Targets) ||
				kind == "pixi.lock" && pixiInstalls(locked.Files[kind], tool, e.Targets) {
				continue
			}
			if requiresXcode && tool == "xcodebuild" && e.Run.Env["DEVELOPER_DIR"] == "" {
				requireTool(&e.Spec, tool)
			} else if !slices.Contains(e.Needs.Tools, tool) {
				e.ToolHints = append(e.ToolHints, tool)
			}
		}
	}
	if err := e.validate(); err != nil {
		return contract.Submission{}, nil, refusal(64, err.Error())
	}
	name := cmp.Or(cmd.Name, "command")
	a := adapterFile{Project: cmd.Project, Entries: map[string]entry{name: e}}
	p, err := a.selectEntry(name, "")
	if err != nil {
		return contract.Submission{}, nil, err
	}
	p.discovery, p.sent = cmd.Discovery, sent
	p.Source.Git = tree
	if cmd.Resolve {
		sub, err := preview(ctx, root, p, o)
		return sub, nil, err
	}
	if cmd.ReportNamed != nil && len(cmd.Discovery.Named) > 0 {
		cmd.ReportNamed(namedTotal, cmd.Discovery.Named)
	}
	if cmd.Qualify {
		return trialInputs(ctx, root, p, o)
	}
	return lockSelected(ctx, root, p, o, cmd.BeforePublish)
}

// Match the options before the tool in runtime/simulator.sh. Property and
// help commands take no tool, and anything after a tool belongs to it.
func xcrunTool(args []string) string {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch arg {
		case "--sdk", "-sdk", "--toolchain", "-toolchain":
			i++
		case "--":
			if i+1 < len(args) {
				return args[i+1]
			}
			return ""
		case "--find", "-find", "-f", "--run", "-run", "-r", "--no-cache", "-no-cache", "-n",
			"--kill-cache", "-kill-cache", "-k", "--verbose", "-verbose", "-v", "--log", "-log", "-l":
		default:
			if !strings.HasPrefix(arg, "-") {
				return arg
			}
			return ""
		}
	}
	return ""
}

// Trials share one frozen snapshot and have independent queue keys. They
// have no single job ID to record against the ordinary command's receipt.
func trialInputs(ctx context.Context, root string, p selected, o contract.Overrides) (contract.Submission, func(), error) {
	if o.Key != "" && !contract.ValidSubmissionKey(o.Key) {
		return contract.Submission{}, nil, refusal(64, "entry_invalid: invalid submission key")
	}
	pl, err := newPlan(ctx, root, p, o)
	if err != nil {
		return contract.Submission{}, nil, err
	}
	if err := checkNewFanOutOutputs(pl.Spec); err != nil {
		return contract.Submission{}, nil, err
	}
	key, err := pl.identify(ctx, "")
	if err != nil {
		return contract.Submission{}, nil, err
	}
	dir, err := os.MkdirTemp("", "myce-trials-")
	if err != nil {
		return contract.Submission{}, nil, err
	}
	release := func() { os.RemoveAll(dir) }
	f, err := pl.freeze(ctx, dir, key)
	if err != nil {
		release()
		return contract.Submission{}, nil, err
	}
	sub, err := stagedSubmission(dir, receipt{Spec: f.spec, Uploads: f.uploads})
	if err != nil {
		release()
		return contract.Submission{}, nil, err
	}
	sub.Receipt = ""
	return sub, release, nil
}

func lockSelected(ctx context.Context, root string, p selected, o contract.Overrides, beforePublish func(contract.Submission) error) (contract.Submission, func(), error) {
	pl, err := newPlan(ctx, root, p, o)
	if err != nil {
		return contract.Submission{}, nil, err
	}
	key := o.Key
	if key != "" && !contract.ValidSubmissionKey(key) {
		return contract.Submission{}, nil, refusal(64, "entry_invalid: invalid submission key")
	}
	if p.discovery != nil && p.discovery.loose {
		root = "."
	}
	receipts := filepath.Join(root, ".mycelium", "receipts")
	if err = ownFolder(receipts); err != nil {
		return contract.Submission{}, nil, err
	}
	// Unlike priority, --preemptible participates in the queue fingerprint.
	pl.Preemptible = pl.Preemptible || o.Preemptible
	dir, r, release, err := pl.stageEntry(ctx, receipts, key, beforePublish)
	if err != nil {
		return contract.Submission{}, nil, err
	}
	if r.reusedStage {
		source := contract.FileManifest{}
		for name, ref := range r.Spec.Files {
			if contract.SourcePart(name) {
				source[name] = contract.FileRef{SHA256: ref.SHA256, SizeBytes: ref.SizeBytes}
			}
		}
		if err := pl.checkSource(dir, source); err != nil {
			defer release()
			path := filepath.Join(dir, "receipt.json")
			if r.Fingerprint == "" {
				// An older receipt can only be reconstructed if this client
				// understands every field that contributed to the fingerprint.
				f, readErr := os.Open(path)
				if readErr != nil {
					return contract.Submission{}, nil, readErr
				}
				defer f.Close()
				decoder := json.NewDecoder(f)
				decoder.DisallowUnknownFields()
				if decoder.Decode(&receipt{}) != nil {
					return contract.Submission{}, nil, refusal(64, "this saved submission needs a newer myce. Retry with the same key after updating")
				}
				r.Spec.Preemptible = r.Spec.Preemptible || o.Preemptible
				r.Fingerprint = contract.SubmissionFingerprint(r.Spec)
			}
			return contract.Submission{}, nil, &BlockedRetry{err, r.Spec, path, r.Fingerprint}
		}
	}
	sub, err := stagedSubmission(dir, r)
	if pl.sent != nil {
		sub.LeftUntracked = len(pl.sent.unstaged) > 0
		sub.CredentialNote = pl.sent.credentialNote
	}
	if err != nil {
		release()
		return contract.Submission{}, nil, err
	}
	return sub, release, nil
}

func (pl *plan) existingStage(dir, key string) (receipt, bool, error) {
	var r receipt
	err := readJSON(filepath.Join(dir, "receipt.json"), &r)
	if os.IsNotExist(err) {
		return receipt{}, false, nil
	}
	if err != nil {
		return receipt{}, false, err
	}
	if r.Key != key || r.Project != pl.Project {
		return receipt{}, false, errors.New("submission receipt identifies a different project or key")
	}
	if r.Intent != pl.intent {
		if _, err := strconv.ParseUint(r.JobID, 16, 64); err == nil && len(r.JobID) == 16 {
			return receipt{}, false, &ReceiptKeyConflict{JobID: r.JobID}
		}
		msg := "submission_key_conflict: local intent differs; to recover this submission, repeat the original entry, arguments, inputs and overrides with the same --key"
		if r.Spec.Supersedes != "" {
			msg += fmt.Sprintf(" and --supersedes %q from the saved receipt", r.Spec.Supersedes)
		} else if pl.Supersedes != "" {
			msg += " without --supersedes, as in the saved receipt"
		}
		return receipt{}, false, refusal(65, msg+"; use a new --key to create another job")
	}
	r.reusedStage = true
	return r, r.JobID == "" || uploading(dir), nil
}

func (pl *plan) stageEntry(ctx context.Context, receipts, key string, beforePublish func(contract.Submission) error) (string, receipt, func(), error) {
	lockPath := filepath.Join(receipts, "submit.lock")
	lock := func() (func(), error) { return lockCheckout(ctx, lockPath, pl.Deadline, pl.Name, key) }
	dirFor := func(key string) string { return filepath.Join(receipts, digest([]string{pl.Project, key})) }
	// An explicit retry of pending custody keeps its original bytes even
	// when the checkout has moved since the first invocation.
	if key != "" {
		unlock, err := lock()
		if err != nil {
			return "", receipt{}, nil, err
		}
		dir := dirFor(key)
		r, ready, err := pl.existingStage(dir, key)
		if err != nil || ready {
			defer unlock()
			if err != nil {
				return "", receipt{}, nil, err
			}
			return pinSubmission(lockPath, dir, r)
		}
		unlock()
	}

	key, err := pl.identify(ctx, key)
	if err != nil {
		return "", receipt{}, nil, err
	}
	dir := dirFor(key)
	unlock, err := lock()
	if err != nil {
		return "", receipt{}, nil, err
	}
	r, ready, err := pl.existingStage(dir, key)
	if err != nil || ready {
		defer unlock()
		if err != nil {
			return "", receipt{}, nil, err
		}
		return pinSubmission(lockPath, dir, r)
	}
	// An acknowledged receipt may need its canonical source rebuilt. Keep
	// accepting a legacy zero-byte snapshot only when it rebuilds the same tar.
	if r.JobID != "" {
		saved := r.Spec.Files[contract.SourceBundle]
		pl.retrySource = contract.FileRef{SHA256: saved.SHA256, SizeBytes: saved.SizeBytes}
	} else if err := checkNewFanOutOutputs(pl.Spec); err != nil {
		unlock()
		return "", receipt{}, nil, err
	}
	stage, guard, err := beginFreeze(receipts)
	unlock()
	if err != nil {
		return "", receipt{}, nil, err
	}
	defer os.RemoveAll(stage)
	defer guard.Close()
	r, err = pl.prepare(ctx, stage, key, beforePublish == nil)
	if err != nil {
		return "", receipt{}, nil, err
	}
	// Run trials from the guarded private freeze, outside the checkout
	// lock. A failed comparison leaves any prior receipt intact.
	if beforePublish != nil {
		sub, err := stagedSubmission(stage, r)
		if err != nil {
			return "", receipt{}, nil, err
		}
		if err := beforePublish(sub); err != nil {
			return "", receipt{}, nil, err
		}
	}

	unlock, err = lock()
	if err != nil {
		return "", receipt{}, nil, err
	}
	defer unlock()
	dir = dirFor(r.Key)
	current, ready, err := pl.existingStage(dir, r.Key)
	if err != nil {
		return "", receipt{}, nil, err
	}
	if ready {
		return pinSubmission(lockPath, dir, current)
	}
	if err := guard.Close(); err != nil {
		return "", receipt{}, nil, err
	}
	if err := os.Remove(filepath.Join(stage, "prepare.lock")); err != nil {
		return "", receipt{}, nil, err
	}
	if current.JobID != "" {
		if cmp.Or(current.Fingerprint, contract.SubmissionFingerprint(current.Spec)) != r.Fingerprint {
			return "", receipt{}, nil, &ReceiptKeyConflict{JobID: current.JobID}
		}
		// Rebuilding identical upload bytes does not make this a newer request.
		info, err := os.Stat(filepath.Join(dir, "receipt.json"))
		if err != nil {
			return "", receipt{}, nil, err
		}
		if err := writeJSONAt(filepath.Join(stage, "receipt.json"), r, info.ModTime()); err != nil {
			return "", receipt{}, nil, err
		}
	}
	if err := publishStage(stage, dir, current.Key != ""); err != nil {
		return "", receipt{}, nil, err
	}
	return pinSubmission(lockPath, dir, r)
}

func pinSubmission(lockPath, dir string, r receipt) (string, receipt, func(), error) {
	pin, err := os.OpenFile(filepath.Join(dir, "upload.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return "", receipt{}, nil, err
	}
	if err := localfs.TrySharedLock(pin); err != nil {
		pin.Close()
		return "", receipt{}, nil, err
	}
	release := sync.OnceFunc(func() {
		// A crash releases the shared lock too. Cleanup can then reclaim
		// the frozen bytes from an accepted submission.
		pin.Close()
		unlock, err := lockCheckout(context.Background(), lockPath, nil, "", r.Key)
		if err != nil {
			return
		}
		defer unlock()
		var current receipt
		if readJSON(filepath.Join(dir, "receipt.json"), &current) == nil && current.JobID != "" {
			_ = removeStagedFiles(dir, current.Uploads)
		}
	})
	return dir, r, release, nil
}

func stagedSubmission(dir string, r receipt) (contract.Submission, error) {
	sub := contract.Submission{Spec: r.Spec, LocalInputs: map[string]string{}, Receipt: filepath.Join(dir, "receipt.json")}
	// A variant entry's extension is frozen beside its receipt; the CLI
	// registers it before the submit names its digest.
	var x contract.Extension
	if err := readJSON(filepath.Join(dir, "extension.json"), &x); err == nil {
		sub.Extension = &x
	} else if !os.IsNotExist(err) {
		return contract.Submission{}, err
	}
	for name, file := range r.Uploads {
		if name == "files/"+contract.SourceBundle {
			sub.Source = filepath.Join(dir, file)
		} else {
			sub.LocalInputs[strings.TrimPrefix(name, "files/")] = filepath.Join(dir, file)
		}
	}
	return sub, nil
}

// AdapterEntries lists entries in stable order without requiring a default.
func AdapterEntries(path string) ([]string, error) {
	data, err := readDocument(path)
	if err != nil {
		return nil, err
	}
	a, err := decodeAdapter(data)
	if err != nil {
		return nil, refusal(64, "adapter_invalid: "+err.Error())
	}
	return slices.Sorted(maps.Keys(a.Entries)), nil
}

// Advice freezes a job for read-only checks. Variant entries need their
// local recipe even before the first submission registers that digest.
func Advice(ctx context.Context, path, entry string, platform *string) (sub contract.Submission, err error) {
	data, adapter, err := readSpec(path, entry)
	if err != nil {
		return sub, err
	}
	if !adapter {
		return decodeBatch(data, path)
	}
	p, root, err := decodeEntry(ctx, data, path, entry, platform)
	if err != nil {
		return sub, err
	}
	if err := supplyTools(ctx, &p.Spec, root); err != nil {
		return sub, refusal(64, err.Error())
	}
	return preview(ctx, root, p, contract.Overrides{Platform: platform})
}

func preview(ctx context.Context, root string, p selected, o contract.Overrides) (sub contract.Submission, err error) {
	pl, err := newPlan(ctx, root, p, o)
	if err != nil {
		return sub, err
	}
	key, err := pl.identify(ctx, "")
	if err != nil {
		return sub, err
	}
	stage, err := os.MkdirTemp("", "myce-advice-")
	if err != nil {
		return sub, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	f, err := pl.freeze(ctx, stage, key)
	if err != nil {
		return sub, err
	}
	sub.Spec = f.spec
	if f.extension == nil {
		return sub, nil
	}
	x, err := env.Register(*f.extension)
	if err != nil {
		return sub, refusal(64, "adapter_invalid: "+err.Error())
	}
	// Register derived the digest and environment keys from the frozen
	// bundle. Advice needs the locks, never the source or baseline bytes.
	x.Files = nil
	for _, variant := range x.Variants {
		for _, recipe := range variant.Environments {
			maps.DeleteFunc(recipe.Files, func(name string, _ []byte) bool {
				return strings.HasPrefix(name, "extension/")
			})
		}
	}
	sub.Extension = &x
	return sub, nil
}

// The checkout lock protects creation until the private stage has its
// own lock. Cleanup can then distinguish live work from an abandoned stage.
func beginFreeze(receipts string) (string, *os.File, error) {
	stage, err := os.MkdirTemp(receipts, ".freeze-")
	if err != nil {
		return "", nil, err
	}
	guard, err := os.OpenFile(filepath.Join(stage, "prepare.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err == nil {
		if err = localfs.TryLock(guard); err == nil {
			return stage, guard, nil
		}
		guard.Close()
	}
	os.RemoveAll(stage)
	return "", nil, err
}

func (pl *plan) prepare(ctx context.Context, stage, key string, cache bool) (receipt, error) {
	pl.cacheSource = cache
	f, err := pl.freeze(ctx, stage, key)
	if err != nil {
		return receipt{}, err
	}
	if f.extension != nil {
		if err = writeJSON(filepath.Join(stage, "extension.json"), f.extension); err != nil {
			return receipt{}, err
		}
	}
	r := receipt{Key: f.spec.SubmissionKey, Nonce: rand.Text(), Project: pl.Project, Intent: pl.intent, Status: "intent", Source: pl.sent, Spec: f.spec, Uploads: f.uploads}
	r.Fingerprint = contract.SubmissionFingerprint(r.Spec)
	if err = writeJSON(filepath.Join(stage, "receipt.json"), r); err != nil {
		return receipt{}, err
	}
	return r, nil
}

func publishStage(stage, dir string, replacing bool) error {
	if !replacing {
		return localfs.RenameDurable(stage, dir)
	}
	// The old receipt has acknowledged custody and nobody can still
	// upload from it. Retain the acknowledgement through any interrupted
	// rename. Only publish the new intent after every input is durable.
	files, err := os.ReadDir(stage)
	if err != nil {
		return err
	}
	for _, file := range files {
		name := file.Name()
		if name != "receipt.json" {
			if err := os.Rename(filepath.Join(stage, name), filepath.Join(dir, name)); err != nil {
				return err
			}
		}
	}
	target := filepath.Join(dir, "receipt.json")
	if err := localfs.SyncParent(target); err != nil {
		return err
	}
	return localfs.RenameDurable(filepath.Join(stage, "receipt.json"), target)
}

func lockCheckout(ctx context.Context, path string, deadline *time.Time, name, key string) (func(), error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	holder := "myce run pid " + strconv.Itoa(os.Getpid())
	switch {
	case name != "" && key != "":
		holder += " (" + name + ", key " + key + ")"
	case name != "":
		holder += " (" + name + ")"
	case key != "":
		holder += " (key " + key + ")"
	}
	bound, _ := ctx.Deadline()
	if deadline != nil && (bound.IsZero() || deadline.Before(bound)) {
		bound = *deadline
	}
	busy := func() error {
		current := "another local submission"
		if b, err := os.ReadFile(path); err == nil && len(strings.TrimSpace(string(b))) > 0 {
			current = strings.TrimSpace(string(b))
		}
		return refusal(75, "submission_busy: this checkout's submission lock is still held by "+current+"; retry once it finishes")
	}
	for {
		err := localfs.TryLock(f)
		if err == nil {
			if f.Truncate(0) == nil {
				_, _ = f.WriteAt([]byte(holder+" since "+time.Now().UTC().Format(time.RFC3339)), 0)
			}
			// Keep the inode: unlinking would let a waiter and a newcomer
			// lock different files.
			return func() { _ = f.Truncate(0); _ = f.Close() }, nil
		}
		if !localfs.LockBusy(err) {
			f.Close()
			return nil, err
		}
		remaining := 50 * time.Millisecond
		if !bound.IsZero() {
			remaining = time.Until(bound)
		}
		if remaining <= 0 {
			f.Close()
			return nil, busy()
		}
		// flock has no cancellable blocking form; poll it.
		t := time.NewTimer(min(50*time.Millisecond, remaining))
		select {
		case <-ctx.Done():
			t.Stop()
			f.Close()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, busy()
			}
			return nil, ctx.Err()
		case <-t.C:
		}
	}
}

// Batch reads a `myce submit` job file: one strict YAML job, advanced
// folded. Its inputs stay local paths for the caller to upload.
func Batch(path string) (contract.Submission, error) {
	data, err := readDocument(path)
	if err != nil {
		return contract.Submission{}, err
	}
	sub, err := decodeBatch(data, path)
	if err != nil {
		return contract.Submission{}, err
	}
	return sub, checkNewFanOutOutputs(sub.Spec)
}

func checkNewFanOutOutputs(spec contract.Spec) error {
	if spec.FanOut == nil || len(spec.FanOut.Pieces) < 2 {
		return nil
	}
	for _, name := range slices.Sorted(maps.Keys(spec.Outputs)) {
		if strings.Contains(name, "{}") {
			return refusal(64, fmt.Sprintf("nothing sent: output %q uses {}. Give each piece's file the same basename or declare an output folder with a trailing slash", name))
		}
	}
	return nil
}

func decodeBatch(data []byte, path string) (contract.Submission, error) {
	var s contract.Spec
	if err := strict(data, &s); err != nil {
		return contract.Submission{}, err
	}
	if err := yaml.Unmarshal(data, &authoredFields{}); err != nil {
		return contract.Submission{}, err
	}
	if err := s.FoldAuthoredAdvanced(); err != nil {
		return contract.Submission{}, err
	}
	if s.Pipeline == nil {
		if err := attachLock(&s.Environment, filepath.Dir(path)); err != nil {
			return contract.Submission{}, refusal(64, "job_environment_invalid: "+err.Error())
		}
	} else if len(s.Inputs) != 0 {
		return contract.Submission{}, refusal(64, pipelineInputs)
	}
	normalizeRequirements(&s.Environment)
	s.AuthoringOrigin = "job_spec"
	submittedJob(&s)
	err := lowerStages(s.Pipeline, path)
	if err != nil {
		s.Pipeline = nil
	}
	return contract.Submission{Spec: s, LocalInputs: s.Inputs}, err
}

// Command lowers `myce run -- CMD`: a CPU command unless gpu names an
// accelerator, with a random key unless one is given.
func Command(o contract.Overrides, cmd []string, gpu string, cpu int, project, class, name string) (contract.Spec, error) {
	if len(cmd) == 0 || cmd[0] == "" {
		return contract.Spec{}, refusal(64, "usage: myce run [flags] -- CMD...")
	}
	if cpu < 0 {
		return contract.Spec{}, refusal(64, "cpu must be positive")
	}
	if project == "" {
		project = "default"
	}
	s := contract.Spec{AuthoringOrigin: "command", Name: name, Project: project, Class: class, SubmissionKey: o.Key,
		Run: contract.RunSpec{Command: cmd}, Needs: contract.ResourceNeeds{CPUCores: cpu, Platform: contract.Platform{Required: []string{"cpu"}}}}
	if o.Class != nil {
		s.Class = *o.Class
	}
	if o.Supersedes != nil {
		s.Supersedes = *o.Supersedes
	}
	if gpu != "" {
		if gpu != "cuda" && gpu != "xpu" && gpu != "metal" {
			return contract.Spec{}, refusal(64, "gpu must be cuda, xpu or metal")
		}
		s.Needs.Platform.Required = []string{gpu}
	}
	if s.Name == "" {
		s.Name = filepath.Base(cmd[0])
	}
	if s.SubmissionKey == "" {
		s.SubmissionKey = "run-" + rand.Text()
	}
	if o.Deadline != nil {
		d, err := time.Parse(time.RFC3339, *o.Deadline)
		if err != nil {
			return contract.Spec{}, refusal(64, "deadline must be RFC3339")
		}
		s.Deadline = &d
	}
	return s, nil
}

// Both static and live checks recognize an adapter by its entries, regardless
// of filename. Each path still decodes the entire document strictly.
func readSpec(path, entry string) ([]byte, bool, error) {
	data, err := readDocument(path)
	if err != nil {
		return nil, false, err
	}
	var probe struct {
		Entries any `yaml:"entries"`
	}
	adapter := yaml.Unmarshal(data, &probe) == nil && probe.Entries != nil
	if !adapter && entry != "" {
		return nil, false, refusal(64, "--entry requires an adapter file")
	}
	return data, adapter, nil
}

// Check is the offline `myce spec check FILE`: an adapter (one entry, or
// every entry when entry is "") or a batch job file, read strictly.
func Check(path, entry string) error {
	data, adapter, err := readSpec(path, entry)
	if err != nil {
		return err
	}
	if adapter {
		a, err := decodeAdapter(data)
		if err != nil {
			return refusal(64, "adapter_invalid: "+err.Error())
		}
		if entry != "" {
			if _, err = a.selectEntry(entry, ""); err != nil {
				return refusal(64, "adapter_invalid: "+err.Error())
			}
		}
		return nil
	}
	sub, err := decodeBatch(data, path)
	if err != nil {
		return err
	}
	if sub.Spec.Pipeline != nil {
		_, _, err = sub.Spec.PreparePipeline()
	} else {
		_, err = sub.Spec.PrepareJob()
	}
	return err
}

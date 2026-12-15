package author

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/localfs"
)

var keyRule = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

// readEntry reads the adapter (default .mycelium/adapter.yaml under the
// working directory, which is the project root) and selects one entry.
func readEntry(adapterPath, name string, narrow *string) (selected, string, error) {
	if adapterPath == "" {
		adapterPath = filepath.Join(".mycelium", "adapter.yaml")
	}
	data, err := os.ReadFile(adapterPath)
	if err != nil {
		return selected{}, "", refusal(64, "adapter_invalid: cannot read adapter")
	}
	return decodeEntry(data, adapterPath, name, narrow)
}

func decodeEntry(data []byte, adapterPath, name string, narrow *string) (selected, string, error) {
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
	return p, root, nil
}

// Entry lowers one adapter entry to a frozen submission: the wire spec with
// its content-derived key, the source bundle and inputs staged under
// .mycelium/receipts, and the receipt that records the job once accepted.
// A repeat with the same code, arguments and inputs returns the same key
// and receipt, so the queue returns the same job.
func Entry(ctx context.Context, adapterPath, entry string, o contract.Overrides) (contract.Submission, error) {
	sub, unlock, err := LockEntry(ctx, adapterPath, entry, o)
	if err == nil {
		unlock()
	}
	return sub, err
}

// LockEntry serializes local staging, then pins just this frozen input
// until the uploader releases it. Concurrent retries share the same bytes.
func LockEntry(ctx context.Context, adapterPath, entry string, o contract.Overrides) (contract.Submission, func(), error) {
	p, root, err := readEntry(adapterPath, entry, o.Platform)
	if err != nil {
		return contract.Submission{}, nil, err
	}
	pl, err := newPlan(ctx, root, p, o)
	if err != nil {
		return contract.Submission{}, nil, err
	}
	key := o.Key
	if key != "" && !keyRule.MatchString(key) {
		return contract.Submission{}, nil, refusal(64, "entry_invalid: invalid submission key")
	}
	receipts := filepath.Join(root, ".mycelium", "receipts")
	if err = os.MkdirAll(receipts, 0700); err != nil {
		return contract.Submission{}, nil, err
	}
	unlock, err := lockCheckout(ctx, filepath.Join(receipts, "submit.lock"), pl.Deadline, pl.Name, key)
	if err != nil {
		return contract.Submission{}, nil, err
	}
	defer unlock()
	sub, err := pl.stageEntry(ctx, receipts, key)
	if err != nil {
		return contract.Submission{}, nil, err
	}
	dir := filepath.Dir(sub.Receipt)
	pin, err := os.OpenFile(filepath.Join(dir, "upload.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return contract.Submission{}, nil, err
	}
	if err := localfs.TrySharedLock(pin); err != nil {
		pin.Close()
		return contract.Submission{}, nil, err
	}
	release := sync.OnceFunc(func() {
		// A crash releases the shared lock too. Cleanup can then reclaim
		// the frozen bytes from an accepted submission.
		pin.Close()
		unlock, err := lockCheckout(context.Background(), filepath.Join(receipts, "submit.lock"), nil, "", key)
		if err != nil {
			return
		}
		defer unlock()
		var r receipt
		if readJSON(sub.Receipt, &r) == nil && r.JobID != "" {
			_ = removeStagedFiles(dir, r.Uploads)
		}
	})
	return sub, release, nil
}

func (pl *plan) stageEntry(ctx context.Context, receipts, key string) (contract.Submission, error) {
	var err error
	stale, _ := filepath.Glob(filepath.Join(receipts, ".prepare-*"))
	for _, s := range stale {
		if err = os.RemoveAll(s); err != nil {
			return contract.Submission{}, err
		}
	}
	var r receipt
	var dir string
	if key != "" {
		dir = filepath.Join(receipts, digest([]string{pl.Project, key}))
		err = readJSON(filepath.Join(dir, "receipt.json"), &r)
		if err == nil && r.Intent != pl.intent {
			msg := "submission_key_conflict: local intent differs; to recover this submission, repeat the original entry, arguments, inputs and overrides with the same --key"
			if r.Spec.Supersedes != "" {
				msg += fmt.Sprintf(" and --supersedes %q from the saved receipt", r.Spec.Supersedes)
			} else if pl.Supersedes != "" {
				msg += " without --supersedes, as in the saved receipt"
			}
			return contract.Submission{}, refusal(65, msg+"; use a new --key to create another job")
		}
		if err != nil && !os.IsNotExist(err) {
			return contract.Submission{}, err
		}
	}
	// A receipt holds the frozen bytes only until the queue accepts them;
	// then it is a record of the job, not a submission. An accepted key is
	// frozen again from the checkout: a queue that knows the key answers it
	// before checking files, and one that does not gets the bytes it needs.
	if r.Key == "" || r.JobID != "" && !uploading(dir) {
		if key, err = pl.identify(ctx, key); err != nil {
			return contract.Submission{}, err
		}
		dir, r = filepath.Join(receipts, digest([]string{pl.Project, key})), receipt{}
		if err = readJSON(filepath.Join(dir, "receipt.json"), &r); err != nil && !os.IsNotExist(err) {
			return contract.Submission{}, err
		}
	}
	if r.Key == "" || r.JobID != "" && !uploading(dir) {
		if r, err = pl.prepare(ctx, receipts, dir, key); err != nil {
			return contract.Submission{}, err
		}
	}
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
		if name == "files/.myce-source.tar" {
			sub.Source = filepath.Join(dir, file)
		} else {
			sub.LocalInputs[strings.TrimPrefix(name, "files/")] = filepath.Join(dir, file)
		}
	}
	return sub, nil
}

// Advice freezes a job for read-only checks. Variant entries need their
// local recipe even before the first submission registers that digest.
func Advice(ctx context.Context, path, entry string, platform *string) (sub contract.Submission, err error) {
	data, adapter, err := readSpec(path, entry)
	if err != nil {
		return sub, err
	}
	if !adapter {
		return decodeBatch(data)
	}
	p, root, err := decodeEntry(data, path, entry, platform)
	if err != nil {
		return sub, err
	}
	pl, err := newPlan(ctx, root, p, contract.Overrides{Platform: platform})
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
	sub.Spec = f.spec.contract()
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

// prepare freezes into a private stage and publishes it with its receipt
// in one rename.
func (pl *plan) prepare(ctx context.Context, receipts, dir, key string) (receipt, error) {
	stage, err := os.MkdirTemp(receipts, ".prepare-")
	if err != nil {
		return receipt{}, err
	}
	defer os.RemoveAll(stage)
	f, err := pl.freeze(ctx, stage, key)
	if err != nil {
		return receipt{}, err
	}
	if f.extension != nil {
		if err = writeJSON(filepath.Join(stage, "extension.json"), f.extension); err != nil {
			return receipt{}, err
		}
	}
	r := receipt{Key: key, Nonce: rand.Text(), Project: pl.Project, Intent: pl.intent, Status: "intent", Spec: f.spec.contract(), Uploads: f.uploads}
	if err = writeJSON(filepath.Join(stage, "receipt.json"), r); err != nil {
		return receipt{}, err
	}
	if err = os.RemoveAll(dir); err != nil { // an accepted receipt this run replaces
		return receipt{}, err
	}
	if err = localfs.RenameDurable(stage, dir); err != nil {
		return receipt{}, err
	}
	return r, nil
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
	data, err := os.ReadFile(path)
	if err != nil {
		return contract.Submission{}, err
	}
	return decodeBatch(data)
}

func decodeBatch(data []byte) (contract.Submission, error) {
	var s spec
	if err := strict(data, &s); err != nil {
		return contract.Submission{}, err
	}
	if err := s.fold(); err != nil {
		return contract.Submission{}, err
	}
	s.AuthoringOrigin = "job_spec"
	out := contract.Submission{Spec: s.contract(), LocalInputs: s.Inputs}
	return out, nil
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
	data, err := os.ReadFile(path)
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
	_, err = decodeBatch(data)
	return err
}

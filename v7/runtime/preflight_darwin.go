package runtime

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// One entry per failed check, even if several jobs needed the same grant.
// Persist the check locally so restarting a worker cannot attest to a repair.
type darwinPreflightCheck struct {
	Parent, Protected string
	Code, Reason      string
	Passed            uint64
	Pending           bool
}

type darwinPreflightJournal struct {
	mu     sync.Mutex
	path   string
	checks map[string]darwinPreflightCheck
	err    error
}

func openDarwinPreflight(cfg Config) *darwinPreflightJournal {
	if !cfg.Installed || cfg.StateRoot == "" {
		return nil
	}
	j := &darwinPreflightJournal{path: filepath.Join(cfg.StateRoot, "plain-job-preflight.json")}
	data, err := os.ReadFile(j.path)
	if err == nil {
		j.err = json.Unmarshal(data, &j.checks)
	} else if !errors.Is(err, os.ErrNotExist) {
		j.err = err
	}
	if j.checks == nil {
		j.checks = make(map[string]darwinPreflightCheck)
	}
	return j
}

func (c darwinPreflightCheck) cause(id string) contract.Cause {
	return contract.Cause{Operation: "launch", Class: "host", Code: c.Code, Reason: c.Reason,
		Preflight: id, PreflightGeneration: c.Passed + 1}
}

func (j *darwinPreflightJournal) refused(cause *contract.Cause, failure *darwinUnsafeSearchGrant) {
	j.mu.Lock()
	defer j.mu.Unlock()
	id := ""
	var check darwinPreflightCheck
	for key, prior := range j.checks {
		if prior.Parent == failure.parent && prior.Protected == failure.protected && prior.Code == cause.Code {
			id, check = key, prior
			break
		}
	}
	if id == "" {
		id = rand.Text()
		check = darwinPreflightCheck{Parent: failure.parent, Protected: failure.protected, Code: cause.Code, Reason: cause.Reason}
	}
	if !check.Pending {
		check.Pending = true
		j.checks[id] = check
		if err := j.save(j.checks); err != nil {
			fmt.Fprintln(os.Stderr, "mycelium runtime: record plain macOS preflight:", err)
		}
	}
	*cause = check.cause(id)
}

func (r *Runner) DarwinPlainJobPreflight() (*contract.Cause, map[string]uint64) {
	if err := r.init(); err != nil {
		return nil, nil
	}
	if h, ok := r.host.(darwinHost); ok && h.preflight != nil {
		return h.preflight.verify()
	}
	return nil, nil
}

func (j *darwinPreflightJournal) verify() (*contract.Cause, map[string]uint64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseDarwinPlainJobIsolation,
			Reason: "could not read the macOS plain-job preflight record"}, nil
	}
	var repaired map[string]darwinPreflightCheck
	for id, check := range j.checks {
		if check.Pending && check.passes() {
			if repaired == nil {
				repaired = maps.Clone(j.checks)
			}
			check.Passed++
			check.Pending = false
			repaired[id] = check
		}
	}
	if repaired != nil {
		if err := j.save(repaired); err == nil {
			j.checks = repaired
		}
	}
	var fault *contract.Cause
	passed := make(map[string]uint64)
	for _, id := range slices.Sorted(maps.Keys(j.checks)) {
		check := j.checks[id]
		if check.Passed > 0 {
			passed[id] = check.Passed
		}
		if fault == nil && check.Pending && check.Code == contract.CauseDarwinPlainJobIsolation {
			cause := check.cause(id)
			fault = &cause
		}
	}
	return fault, passed
}

func (c darwinPreflightCheck) passes() bool {
	var grants []darwinSearchGrant
	if c.Parent != "" {
		info, err := os.Stat(c.Parent)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return false
		}
		if err == nil && info.Mode().Perm()&01 == 0 {
			grants = []darwinSearchGrant{{path: c.Parent, info: info}}
		}
	}
	return darwinCheckSearchGrants(grants, []string{c.Protected}) == nil
}

func (j *darwinPreflightJournal) save(checks map[string]darwinPreflightCheck) error {
	if j.err != nil {
		return j.err
	}
	raw, err := json.Marshal(checks)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(j.path), ".plain-job-preflight-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(raw)
	if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	return localfs.RenameDurable(f.Name(), j.path)
}

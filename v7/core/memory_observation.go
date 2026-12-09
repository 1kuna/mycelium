package core

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// memoryRecipe identifies the actual execution and frozen inputs of a job
// or piece. Scheduling metadata and first-run size hints leave it unchanged.
func memoryRecipe(s contract.Spec) contract.WorkKey {
	run, execution := s.Run, s.Execution
	if execution != nil {
		run = contract.RunSpec{}
		exec := *execution
		exec.Main.MemoryGB = 0
		exec.Sidecars = memorySidecars(exec.Sidecars)
		execution = &exec
	}
	run.MemoryGB = 0
	run.Sidecars = memorySidecars(run.Sidecars)
	environment := s.Environment
	environment.Platforms = nil // the target already scopes memory evidence
	return recipeKey(struct {
		Project      string
		Run          contract.RunSpec
		Execution    *contract.ExecutionSpec
		Environment  contract.Environment
		Extension    string
		Checking     bool
		Args         []string
		Files        contract.FileManifest
		SharedInputs map[string]contract.SharedInput
		Models       map[string]contract.ModelSnapshot
		MemoryLimit  *float64
		Isolation    string
	}{s.Project, run, execution, environment, s.ExtensionDigest, len(s.ExtensionCheck) > 0,
		s.Args, s.Files, s.SharedInputs, s.ModelSnapshots, s.MemoryLimitGB, s.Isolation})
}

func memorySidecars(sidecars []contract.Sidecar) []contract.Sidecar {
	sidecars = slices.Clone(sidecars)
	for i := range sidecars {
		sidecars[i].MemoryGB = 0
	}
	return sidecars
}

func recipeKey(recipe any) contract.WorkKey {
	data, _ := json.Marshal(recipe)
	sum := sha256.Sum256(data)
	return contract.WorkKey("recipe:" + hex.EncodeToString(sum[:]))
}

func memoryWork(j *store.Job) contract.WorkKey {
	key := j.MemoryRecipe
	if key == "" {
		key = memoryRecipe(j.Spec)
	}
	if j.Dependency != nil && len(j.Dependency.Files) > 0 {
		return recipeKey([]string{string(key), contract.ManifestID(j.Dependency.Files)})
	}
	return key
}

// A move can teach R5 only when the current R4 rule would have ordered it.
// Keep the actual cause and peak on the attempt for status and history.
func excludeUnprovenMemoryStop(o *contract.Observation, a *store.Attempt) {
	if o.Outcome == contract.OutcomeJobFault && a.Cause != nil &&
		a.Cause.Code == contract.CauseMemoryOverExpected && !provenMemoryStop(a) {
		o.Outcome = contract.OutcomePlanned
	}
}

func provenMemoryStop(a *store.Attempt) bool {
	if a.StartedAt == nil {
		return false
	}
	if a.Cause.RAMAtReserve {
		return true
	}
	if a.Cause.Reason == "" {
		return a.Stop != nil && a.Stop.Cause == contract.StopMemory && a.Stop.RAMAtReserve
	}
	// Older workers kept only a human-readable reading. The older keep
	// threshold and unqualified queue moves cannot establish a shortage.
	// Equal rounded readings cannot prove which side of the reserve it was.
	name, reading, ok := strings.Cut(a.Cause.Reason, ": footprint ")
	if !ok || (name != "host RAM" && name != "unified memory") {
		return false
	}
	_, reading, ok = strings.Cut(reading, "(free ")
	var free, reserve float64
	n, _ := fmt.Sscanf(reading, "%f GiB, reserve %f GiB,", &free, &reserve)
	return ok && n == 2 && free >= 0 && free < reserve
}

// loadObservations recovers memory recipes from retained job specs and
// checks old memory moves against their attempt evidence. Each affected
// job and its indexed attempts are read at most once. Imports without a
// retained job cannot teach an exact recipe.
func (q *Queue) loadObservations(tx *store.Tx) error {
	stops := map[string][]*store.Attempt{}
	recipes := map[string]contract.WorkKey{}
	return tx.Scan(store.Observations, "n > 0 ORDER BY n", nil, func(_ string, data []byte) error {
		var o contract.Observation
		if err := json.Unmarshal(data, &o); err != nil {
			return err
		}
		if o.MemoryWork == "" && o.Job != "" && len(o.Peaks) > 0 &&
			(o.Outcome == contract.OutcomeAccepted || o.Outcome == contract.OutcomeJobFault || o.Outcome == contract.OutcomeHostFault) {
			key, seen := recipes[o.Job]
			if !seen {
				j := q.jobs[o.Job]
				if j == nil {
					var err error
					j, err = tx.Job(o.Job)
					if err != nil {
						return err
					}
				}
				if j != nil {
					key = memoryWork(j)
				}
				recipes[o.Job] = key
			}
			o.MemoryWork = key
		}
		if o.Outcome == contract.OutcomeJobFault && o.Job != "" && len(o.Peaks) != 0 {
			as, seen := stops[o.Job]
			if !seen {
				if err := tx.Attempts("job=?", []any{o.Job}, func(a *store.Attempt) error {
					if a.EndedAt != nil && a.Cause != nil && a.Cause.Code == contract.CauseMemoryOverExpected {
						as = append(as, a)
					}
					return nil
				}); err != nil {
					return err
				}
				stops[o.Job] = as
			}
			for _, a := range as {
				if a.VariantKey == o.Variant && a.Machine == o.Machine && a.EndedAt.Equal(o.At) && maps.Equal(a.Peaks, o.Peaks) {
					excludeUnprovenMemoryStop(&o, a)
					break
				}
			}
		}
		q.obs = append(q.obs, o)
		return nil
	})
}

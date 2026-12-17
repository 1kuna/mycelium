package core

import (
	"bytes"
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

// siblingRecipe identifies the execution recipe shared across siblings
// (command, environment, extension, sidecars, models, memory limit and
// isolation) while leaving out per-piece inputs, upstream files and piece
// arguments. Changing the command or environment produces a new sibling key.
func siblingRecipe(s contract.Spec) contract.WorkKey {
	if s.ExtensionDigest != "" && len(s.ExtensionCheck) > 0 {
		// A check measures the check, not the extension's work.
		return contract.WorkKey("extension-check:" + s.ExtensionDigest)
	}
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
	environment.Platforms = nil
	source := contract.FileManifest{}
	if snapshot, ok := s.Files[".myce-source.tar"]; ok {
		source[".myce-source.tar"] = snapshot
	}
	command := run.Command
	if execution != nil {
		command = execution.Main.Command
	}
	for _, arg := range command {
		if file, ok := s.Files[strings.TrimPrefix(arg, "./")]; ok {
			source[arg] = file
		}
	}
	data, _ := json.Marshal(struct {
		Project     string
		Run         contract.RunSpec
		Execution   *contract.ExecutionSpec
		Environment contract.Environment
		Extension   string
		Args        []string
		Models      map[string]contract.ModelSnapshot
		MemoryLimit *float64
		Isolation   string
		Source      contract.FileManifest
	}{s.Project, run, execution, environment, s.ExtensionDigest, s.Args, s.ModelSnapshots, s.MemoryLimitGB, s.Isolation, source})
	sum := sha256.Sum256(data)
	return contract.WorkKey("sibling:" + hex.EncodeToString(sum[:]))
}

func workRecipe(j, parent *store.Job) contract.WorkKey {
	if j.WorkRecipe != "" {
		return j.WorkRecipe
	}
	if parent != nil {
		if parent.WorkRecipe != "" {
			return parent.WorkRecipe
		}
		return siblingRecipe(parent.Spec)
	}
	return siblingRecipe(j.Spec)
}

func isWorkRecipe(k contract.WorkKey) bool {
	s := string(k)
	return strings.HasPrefix(s, "sibling:") || strings.HasPrefix(s, "extension-check:")
}

// memoryRecipe identifies the actual execution and frozen inputs of a job
// or piece. Scheduling metadata and first-run size hints leave it unchanged.
func memoryRecipe(s contract.Spec) contract.WorkKey {
	return (&recipeManifest{}).key(s)
}

// A planner walk keeps one encoded base manifest. The first recipe is
// memoized by its normalized bytes, so identical shards also skip hashing.
type recipeManifest struct {
	files, firstHead, firstTail []byte
	firstKey                    contract.WorkKey
}

func (m *recipeManifest) key(s contract.Spec) contract.WorkKey {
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
	// Preserve the original JSON object byte for byte. Marshal both
	// sides of Files as ordinary structs so encoding/json still owns
	// field ordering, escaping and the distinction between null and {}.
	head, headErr := json.Marshal(struct {
		Project     string
		Run         contract.RunSpec
		Execution   *contract.ExecutionSpec
		Environment contract.Environment
		Extension   string
		Checking    bool
		Args        []string
	}{s.Project, run, execution, environment, s.ExtensionDigest, len(s.ExtensionCheck) > 0, s.Args})
	tail, tailErr := json.Marshal(struct {
		SharedInputs map[string]contract.SharedInput
		Models       map[string]contract.ModelSnapshot
		MemoryLimit  *float64
		Isolation    string
	}{s.SharedInputs, s.ModelSnapshots, s.MemoryLimitGB, s.Isolation})
	if headErr != nil || tailErr != nil {
		// Historically json.Marshal's nil result was hashed on error.
		return recipeKeyFromSum(sha256.Sum256(nil))
	}
	if m.firstKey != "" && bytes.Equal(head, m.firstHead) && bytes.Equal(tail, m.firstTail) {
		return m.firstKey
	}
	if m.files == nil {
		m.files, _ = json.Marshal(s.Files)
	}
	hash := sha256.New()
	hash.Write(head[:len(head)-1])
	hash.Write([]byte(`,"Files":`))
	hash.Write(m.files)
	hash.Write([]byte(","))
	hash.Write(tail[1:])
	var sum [sha256.Size]byte
	hash.Sum(sum[:0])
	key := recipeKeyFromSum(sum)
	if m.firstKey == "" {
		m.firstHead, m.firstTail, m.firstKey = head, tail, key
	}
	return key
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
	return recipeKeyFromSum(sha256.Sum256(data))
}

func recipeKeyFromSum(sum [sha256.Size]byte) contract.WorkKey {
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

// An ordinary non-memory command failure (for example a script bug) must not
// double RAM E just because its peak passed the grant above reserve: R4 stops
// RAM shortages and the kernel reports OOM kills explicitly. Card OverE stays
// because discrete device OOM surfaces as a command exit.
func stripNonMemoryRAMRaise(o *contract.Observation, a *store.Attempt) {
	if o.Outcome != contract.OutcomeJobFault || a.Cause == nil {
		return
	}
	if a.Cause.Code == contract.CauseMemoryOverExpected || a.Cause.Code == "memory_killed" {
		return
	}
	pk, ok := o.Peaks["ram"]
	if !ok || !pk.OverE || pk.Killed {
		return
	}
	o.Peaks = maps.Clone(o.Peaks)
	pk.OverE = false
	o.Peaks["ram"] = pk
}

func provenMemoryStop(a *store.Attempt) bool {
	if a.StartedAt == nil || a.Cause == nil {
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

// loadObservations recovers exact and sibling execution recipes from retained
// job specs and checks old memory moves against their attempt evidence. Each
// affected job and its indexed attempts are read at most once. Imports without
// a retained job cannot teach an exact or sibling memory recipe.
func (q *Queue) loadObservations(tx *store.Tx) error {
	type recipePair struct{ memory, work contract.WorkKey }
	stops := map[string][]*store.Attempt{}
	recipes := map[string]recipePair{}
	return tx.Scan(store.Observations, "n > 0 ORDER BY n", nil, func(_ string, data []byte) error {
		var o contract.Observation
		if err := json.Unmarshal(data, &o); err != nil {
			return err
		}
		if o.Job != "" && (o.MemoryWork == "" && len(o.Peaks) > 0 || !isWorkRecipe(o.Work)) &&
			(o.Outcome == contract.OutcomeAccepted || o.Outcome == contract.OutcomeJobFault || o.Outcome == contract.OutcomeHostFault) {
			rec, seen := recipes[o.Job]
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
					var parent *store.Job
					if j.Parent != "" {
						parent = q.jobs[j.Parent]
						if parent == nil {
							var err error
							parent, err = tx.Job(j.Parent)
							if err != nil {
								return err
							}
						}
					}
					rec = recipePair{memory: memoryWork(j), work: workRecipe(j, parent)}
				}
				recipes[o.Job] = rec
			}
			if o.MemoryWork == "" && len(o.Peaks) > 0 {
				o.MemoryWork = rec.memory
			}
			if rec.work != "" {
				o.Work = rec.work
			}
		}
		if o.Outcome == contract.OutcomeJobFault && o.Job != "" && len(o.Peaks) != 0 {
			as, seen := stops[o.Job]
			if !seen {
				if err := tx.Attempts("job=?", []any{o.Job}, func(a *store.Attempt) error {
					if a.EndedAt != nil && a.Cause != nil {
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
					stripNonMemoryRAMRaise(&o, a)
					excludeUnprovenMemoryStop(&o, a)
					break
				}
			}
		}
		q.obs = append(q.obs, o)
		return nil
	})
}

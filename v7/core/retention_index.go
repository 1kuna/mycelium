package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/launch"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// Links are immutable for the life of the job. Even an unbounded historical
// ID costs one digest. Only the live index decides whether they protect it.
type jobLinks [3][sha256.Size]byte

func references(j *pagedJob, supersedes string) jobLinks {
	var dependency string
	if j.Spec.After != nil {
		dependency = j.Spec.After.Job
	}
	return jobLinks{sha256.Sum256([]byte(j.Parent)), sha256.Sum256([]byte(dependency)), sha256.Sum256([]byte(supersedes))}
}

func linkDigest(id string) string {
	digest := sha256.Sum256([]byte(id))
	return string(digest[:])
}

func putLinks(b *paged.Batch, row int64, links jobLinks) error {
	var raw [3 * sha256.Size]byte
	for i, digest := range links {
		copy(raw[i*sha256.Size:], digest[:])
	}
	return b.Put(maintenanceKey(jobReferences, uint64(row)), 0, int64(len(raw)), bytes.NewReader(raw[:]))
}

func readLinks(v *paged.View, row int64) (jobLinks, error) {
	var raw bytes.Buffer
	if err := v.Copy(maintenanceKey(jobReferences, uint64(row)), &raw); err != nil {
		return jobLinks{}, err
	}
	var links jobLinks
	if raw.Len() != len(links)*sha256.Size {
		return links, paged.ErrCorrupt
	}
	for i := range links {
		copy(links[i][:], raw.Next(sha256.Size))
	}
	return links, nil
}

func liveReferences(v *paged.View) (jobNames, error) {
	named := jobNames{}
	err := store.LookupRows(v, store.Jobs, "live", int64(1), func(row int64) error {
		links, err := readLinks(v, row)
		if err != nil {
			return err
		}
		for _, id := range links {
			named[string(id[:])] = true
		}
		return nil
	})
	return named, err
}

// Immutable fields used by wait and delivery but absent from the bounded control
// projection. Only the activation pass reads an imported source.
type waitFields struct {
	NoLogs          bool                 `json:"no_logs,omitempty"`
	Deadline        *time.Time           `json:"deadline,omitempty"`
	ExpectedMinutes float64              `json:"expected_minutes,omitempty"`
	Reason          string               `json:"reason,omitempty"`
	NeedsYou        string               `json:"needs_you,omitempty"`
	Diagnostic      string               `json:"diagnostic_code,omitempty"`
	LastHold        *contract.Hold       `json:"last_hold,omitempty"`
	PieceHolds      []contract.PieceHold `json:"piece_holds,omitempty"`
	StartBuildWait  *store.BuildWait     `json:"start_build_wait,omitempty"`
}

func waitKey(row int64) paged.Key {
	k := maintenanceKey(jobReferences, uint64(row))
	k.Ordinal = 1
	return k
}

func (w waitFields) restore(j *pagedJob) {
	j.Spec.Deadline, j.Spec.ExpectedMinutes = w.Deadline, w.ExpectedMinutes
	if w.NoLogs {
		j.Spec.Logs = "none"
	}
	if j.OriginalReason {
		j.Reason = w.Reason
	}
	if j.OriginalNeeds {
		j.NeedsYou = w.NeedsYou
	}
	if j.OriginalDiagnostic {
		j.Diagnostic = w.Diagnostic
	}
	if !j.WorkerUpdated && j.SpecRef >= 1<<63 {
		j.LastHold, j.PieceHolds = w.LastHold, w.PieceHolds
		if j.StartBuildWait != nil {
			j.StartBuildWait = w.StartBuildWait
		}
	}
}

type activationRow struct {
	row     int64
	links   jobLinks
	wait    string
	assets  []paged.Key
	partial *detachedJob
}

// One private, replayable decision. The activation marker and all rows
// publish together. No traffic observes a partially indexed generation.
type activation struct {
	rows     []activationRow
	obsolete []uint64
}

func (a *adminCommand) prepareReferences(ctx context.Context, e *executor, base paged.Root) error {
	x := new(activation)
	a.value = x
	return e.data.ReadActivation(ctx, func(v *paged.View) error {
		if v.Root() != base {
			return paged.ErrBase
		}
		if active, err := detachedExpiryActive(v); err != nil || active {
			return err
		}
		checkpoints := map[uint64]bool{}
		jobs := map[string]int{}
		err := planRows(v, store.Jobs, func(v *paged.View, row int64) error {
			key, err := store.LiveJobData(v, row)
			if err != nil {
				return err
			}
			var j pagedJob
			if err := readJSON(v, key, &j); err != nil {
				return err
			}
			entry := activationRow{row: row, assets: payloadRanges(&j, 0)}
			checkpoints[j.CheckpointRef] = true
			type specFields struct {
				Logs            string     `json:"logs"`
				Supersedes      string     `json:"supersedes"`
				Deadline        *time.Time `json:"deadline"`
				ExpectedMinutes float64    `json:"expected_minutes"`
			}
			var source struct {
				waitFields
				Spec specFields `json:"spec"`
			}
			source.Spec = specFields{j.Spec.Logs, j.Spec.Supersedes, j.Spec.Deadline, j.Spec.ExpectedMinutes}
			if j.SpecRef != 0 {
				k := paged.Key{Space: paged.JobSpec, Owner: j.SpecRef}
				if j.SpecRef >= 1<<63 {
					err = readJSON(v, k, &source)
				} else {
					err = readJSON(v, k, &source.Spec)
				}
				if errors.Is(err, paged.ErrMissing) && j.SpecRef >= 1<<63 && j.State.Terminal() {
					// The previous expiry algorithm erased the seed payload before
					// removing its row. Retire that row at the activation boundary.
					d, err := detachRecord(v, &j, row)
					if err != nil {
						return err
					}
					entry.partial = &d
				} else if err != nil {
					return err
				}
			}
			entry.links = references(&j, source.Spec.Supersedes)
			source.Deadline, source.ExpectedMinutes = source.Spec.Deadline, source.Spec.ExpectedMinutes
			source.NoLogs = source.Spec.Logs == "none"
			raw, err := json.Marshal(source.waitFields)
			if err != nil {
				return err
			}
			entry.wait = string(raw)
			jobs[j.ID] = len(x.rows)
			x.rows = append(x.rows, entry)
			return nil
		})
		if err != nil {
			return err
		}
		// An outstanding launch may still pin an older checkpoint. Give it
		// to the same job even if a newer generation has replaced its pointer.
		for r, err := v.Seek(paged.Key{Space: paged.Worker, Owner: workerLaunch}); ; r, err = v.Next(r.Key) {
			if err == io.EOF || err == nil && (r.Space != paged.Worker || r.Owner != workerLaunch) {
				break
			}
			if err != nil {
				return err
			}
			var desc launchRecord
			if err := readJSON(v, r.Key, &desc); err != nil {
				return err
			}
			owner := desc.Keys[launch.Checkpoint].Owner
			if index, ok := jobs[desc.Header.Launch.Ref.Job]; ok && !checkpoints[owner] && owner != 0 {
				checkpoints[owner] = true
				entry := &x.rows[index]
				entry.assets = append(entry.assets, paged.Key{Space: paged.Checkpoint, Owner: owner}, paged.Key{Space: paged.LaunchFiles, Owner: owner})
			}
		}
		// Old publications have no inverse link after replacement. Walk one
		// key per native checkpoint generation and retire only unreachable ones.
		k := paged.Key{Space: paged.Checkpoint}
		for {
			r, err := v.Seek(k)
			if err == io.EOF || err == nil && (r.Space != k.Space || r.Owner >= 1<<63) {
				break
			}
			if err != nil {
				return err
			}
			if !checkpoints[r.Owner] {
				x.obsolete = append(x.obsolete, r.Owner)
			}
			k.Owner = r.Owner + 1
		}
		return nil
	})
}

func (a *adminCommand) indexReferences(t *store.PagedTx, c *paged.Cursor, r *pruneResult, finish func() (bool, error)) (bool, error) {
	x := a.value.(*activation)
	b := t.Batch()
	r.Removed = 0
	if c.Ordinal < uint64(len(x.rows)) {
		entry := x.rows[c.Ordinal]
		if entry.partial != nil {
			if err := retireRow(t, *entry.partial); err != nil {
				return false, err
			}
		} else {
			if c.After.Space == 0 {
				done, err := b.Compose(c, waitKey(entry.row), paged.Part{Text: entry.wait})
				if done {
					c.After = waitKey(entry.row)
				}
				return false, err
			}
			c.After = paged.Key{}
			if err := putLinks(b, entry.row, entry.links); err != nil {
				return false, err
			}
			if len(entry.assets) > 0 {
				if err := putJSON(b, maintenanceKey(jobAssets, uint64(entry.row)), entry.assets); err != nil {
					return false, err
				}
			}
		}
		c.Ordinal++
		return false, nil
	}
	if n := c.Ordinal - uint64(len(x.rows)); n < uint64(len(x.obsolete)) {
		owner := x.obsolete[n]
		for _, space := range []paged.Space{paged.Checkpoint, paged.LaunchFiles} {
			k := paged.Key{Space: space, Owner: owner}
			next, err := b.View().Seek(k)
			if err != nil && err != io.EOF {
				return false, err
			}
			if err == nil && next.Space == space && next.Owner == owner {
				c.After = next.Key
				return false, b.Delete(next.Key)
			}
		}
		c.Ordinal++
		return false, nil
	}
	if err := putJSON(b, maintenanceKey(detachedExpiryVersion, 0), true); err != nil {
		return false, err
	}
	return finish()
}

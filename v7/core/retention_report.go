package core

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// PruneRecords is report-only for this release. The serving maintenance loop
// enters here and never reaches the decision-publishing retention pass.
func (m *Member) PruneRecords(ctx context.Context) error {
	if !m.retentionReported.CompareAndSwap(false, true) {
		return nil
	}
	if err := m.reportRetention(ctx); err != nil {
		m.retentionReported.Store(false)
		return err
	}
	return nil
}

func (m *Member) reportRetention(ctx context.Context) (err error) {
	clock := contract.SystemClock{}
	start := clock.Now()
	cutoff := m.clock.Now().Add(-RecordRetention)
	root := m.exec.data.Current()
	log.Printf("queue retention report: status=incomplete root=%x sequence=%d cutoff=%s", root.Digest, root.Sequence, cutoff.UTC().Format(time.RFC3339Nano))
	defer func() {
		if err != nil {
			log.Printf("queue retention report: status=incomplete elapsed=%s reason=%q", clock.Now().Sub(start), err)
		}
	}()

	meter := new(paged.ReadMeter)
	ctx = meter.Context(ctx)
	return m.withRetentionReportRoot(ctx, func(v *paged.View, seed *store.Tx) error {
		root := v.Root()
		log.Printf("queue retention report: phase=control-image root=%x sequence=%d cutoff=%s", root.Digest, root.Sequence, cutoff.UTC().Format(time.RFC3339Nano))
		if err := reportProjectionUsage(v); err != nil {
			return err
		}
		image, err := retentionControlAt(v)
		if err != nil {
			return err
		}
		witnesses := make(map[int64]string)
		if seed != nil {
			if err := planRows(v, store.Jobs, func(v *paged.View, row int64) error {
				return reportWitness(v, seed, row, witnesses)
			}); err != nil {
				return err
			}
		}
		return reportEligibleFamilies(v, image, witnesses, cutoff, start, meter, seed != nil)
	})
}

func reportEligibleFamilies(v *paged.View, image *retentionControl, witnesses map[int64]string, cutoff, start time.Time, meter *paged.ReadMeter, conversionComplete bool) error {
	clock := contract.SystemClock{}
	lastProgress := clock.Now()
	root := v.Root()
	var eligible, eligibleMembers, ambiguous, examined int
	var totals familyUsage
	detachable, uncertain := make(map[string]bool), make(map[string]bool)
	for next := uint64(0); ; {
		x := new(jobExpiry)
		if err := x.selectFamily(v, next, func(row int64) (*pagedJob, []int64, error) {
			examined++
			return image.candidate(row, cutoff, witnesses)
		}); err != nil {
			return err
		}
		for _, finding := range x.findings {
			ambiguous++
			uncertain[finding.id] = true
			log.Printf("queue retention report: root=%x outcome=retain id=%q reason=%q", root.Digest, finding.id, finding.reason)
		}
		if len(x.family) != 0 {
			eligible++
			eligibleMembers += len(x.family)
			detachable[x.root.ID] = true
			usage, err := expiryFamilyUsage(v, image, x)
			if err != nil {
				return err
			}
			totals.rowBytes += usage.rowBytes
			totals.indexBytes += usage.indexBytes
			totals.ownedPayloadBytes += usage.ownedPayloadBytes
			log.Printf("queue retention report: root=%x outcome=detach id=%q members=%d row_bytes=%d index_bytes=%d owned_payload_bytes=%d",
				root.Digest, x.root.ID, len(x.family), usage.rowBytes, usage.indexBytes, usage.ownedPayloadBytes)
		}
		if clock.Now().Sub(lastProgress) >= 2*time.Second {
			log.Printf("queue retention report: phase=eligibility elapsed=%s rows=%d pages=%d bytes=%d", clock.Now().Sub(start), examined, meter.Pages.Load(), meter.Bytes.Load())
			lastProgress = clock.Now()
		}
		next = x.next
		if next == 0 {
			break
		}
	}
	if err := v.Context().Err(); err != nil {
		return err
	}
	summary := summarizeRetention(image, witnesses, cutoff, detachable, uncertain)
	summary.report(root)
	log.Printf("queue retention report: status=complete root=%x elapsed=%s rows=%d pages=%d bytes=%d families=%d members=%d eligible=%d ambiguous=%d markers=%d conversion_complete=%t eligible_members=%d eligible_row_bytes=%d eligible_index_bytes=%d eligible_owned_payload_bytes=%d",
		root.Digest, clock.Now().Sub(start), examined, meter.Pages.Load(), meter.Bytes.Load(), summary.families, summary.members,
		eligible, ambiguous, len(witnesses), conversionComplete, eligibleMembers, totals.rowBytes, totals.indexBytes, totals.ownedPayloadBytes)
	return nil
}

// Verify the sealed baseline before pinning the projection for the report.
// The pin spans image construction, marker verification and eligibility.
// The private image is never registered with the publication path.
func (m *Member) withRetentionReportRoot(ctx context.Context, inspect func(*paged.View, *store.Tx) error) error {
	var pin string
	var root paged.Root
	err := m.bulkRead(ctx, func(v *paged.View) error {
		root = v.Root()
		var err error
		pin, err = v.ConversionPin()
		return err
	})
	if err == nil {
		var inspecting bool
		err = m.withVerifiedRetentionSeed(ctx, root, pin, func(sequence uint64, seed *store.Tx) error {
			return m.bulkRead(ctx, func(v *paged.View) error {
				if v.Root().Cluster != root.Cluster {
					return store.ErrManifest
				}
				if err := bindRetentionProof(v, retentionProofHeader{Pin: pin, Sequence: sequence}, v.Root().Sequence); err != nil {
					return err
				}
				inspecting = true
				return inspect(v, seed)
			})
		})
		if err == nil || inspecting {
			return err
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	log.Printf("queue retention report: phase=conversion status=incomplete reason=%q", err)
	return m.bulkRead(ctx, func(v *paged.View) error { return inspect(v, nil) })
}

func (m *Member) withVerifiedRetentionSeed(ctx context.Context, root paged.Root, pin string, inspect func(uint64, *store.Tx) error) error {
	log.Printf("queue retention report: phase=verify-conversion root=%x", root.Digest)
	seedPath := filepath.Join(m.exec.scratch, "seed.db")
	clock := contract.SystemClock{}
	start := clock.Now()
	batchStart := start
	var rows, bytes, batchBytes int64
	return store.ConversionHistoryFiles(ctx, m.config.DB, seedPath, fmt.Sprintf("%x", root.Cluster), pin, func(n int64, row bool) {
		bytes += n
		batchBytes += n
		if batchBytes >= 1<<20 {
			// Space the checksum reads between foreground work, using the
			// same duty cycle as the serving expiry scan.
			select {
			case <-ctx.Done():
			case <-clock.After(3 * clock.Now().Sub(batchStart)):
			}
			batchStart, batchBytes = clock.Now(), 0
		}
		if row {
			rows++
			if rows%16384 == 0 {
				log.Printf("queue retention report: phase=verify-conversion elapsed=%s rows=%d bytes=%d", clock.Now().Sub(start), rows, bytes)
			}
		}
	}, func(sequence uint64, seed *store.Tx) error {
		if sequence > root.Sequence {
			return store.ErrManifest
		}
		log.Printf("queue retention report: phase=conversion sequence=%d baseline=verified rows=%d bytes=%d", sequence, rows, bytes)
		return inspect(sequence, seed)
	})
}

func reportWitness(v *paged.View, seed *store.Tx, row int64, witnesses map[int64]string) error {
	visible, err := store.VisibleJobRow(v, row)
	if err != nil || !visible {
		return err
	}
	id, err := deliveryColumn(v, store.Jobs, row, "id")
	if err != nil {
		return reportUnconfirmed(v, fmt.Sprintf("jobs/%d", row), err)
	}
	j, err := loadControl(v, id)
	if err != nil {
		return reportUnconfirmed(v, id, err)
	}
	if j.SpecRef != store.Column(store.Jobs, row, "data").Seq {
		return nil
	}
	baseline, found, err := seed.ConversionJob(id)
	if err != nil {
		return reportUnconfirmed(v, id, err)
	}
	if !found {
		return reportUnconfirmed(v, id, uncertainExpiry{"job missing from the verified conversion"})
	}
	if _, err := conversionBaseline(id, baseline).witness(v); err != nil {
		return reportUnconfirmed(v, id, err)
	}
	witnesses[row] = id
	log.Printf("queue retention report: root=%x outcome=mark id=%q row=%d", v.Root().Digest, id, row)
	return nil
}

func reportUnconfirmed(v *paged.View, id string, err error) error {
	if !isUncertainExpiry(err) {
		return err
	}
	log.Printf("queue retention report: root=%x outcome=unconfirmed-marker id=%q reason=%q", v.Root().Digest, id, err)
	return nil
}

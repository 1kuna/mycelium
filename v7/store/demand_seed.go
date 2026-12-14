package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"time"

	"mycelium/v7/internal/paged"
)

// Resolve family ownership before decoding any file. Source rowids are
// stable even when the child precedes its parent in the source scan.
func seedFamily(ctx context.Context, tx *sql.Tx, j *PagedJob) (map[string]uint64, error) {
	var parent, piece string
	row := int64(j.SpecRef ^ signBit)
	err := tx.QueryRowContext(ctx, `SELECT coalesce(json_extract(data,'$.parent'),''),coalesce(json_extract(data,'$.piece'),'') FROM jobs WHERE rowid=?`, row).Scan(&parent, &piece)
	if err != nil {
		return nil, err
	}
	if parent != "" {
		err = tx.QueryRowContext(ctx, "SELECT rowid FROM jobs WHERE id=?", parent).Scan(&row)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
	}
	rows, err := tx.QueryContext(ctx, `SELECT p.key+1,json_extract(p.value,'$.key') FROM jobs j,json_each(j.data,'$.spec.fan_out.pieces') p WHERE j.rowid=?`, row)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	pieces := map[string]uint64{}
	for rows.Next() {
		var n uint64
		var key string
		if err := rows.Scan(&n, &key); err != nil {
			return nil, err
		}
		if n > 256 {
			return nil, paged.ErrCorrupt
		}
		pieces[key] = n
	}
	if parent != "" && pieces[piece] != 0 {
		j.ManifestRef = uint64(row) ^ signBit
		j.PieceNumber = pieces[piece]
	}
	return pieces, rows.Err()
}

type seedOverlay struct {
	key  paged.Key
	name string
}

func seedShadows(b *paged.Batch, owner uint64, overlays []seedOverlay, ranges map[uint64]*LaunchRange) error {
	if len(overlays) == 0 {
		return nil
	}
	byName := map[string][]paged.Key{}
	for _, o := range overlays {
		byName[o.name] = append(byName[o.name], o.key)
	}
	v := b.View()
	after := paged.Key{Space: paged.Manifest, Owner: owner}
	for {
		r, err := v.Next(after)
		if err == io.EOF || err == nil && (r.Space != paged.Manifest || r.Owner != owner || r.Seq != 0) {
			return nil
		}
		if err != nil {
			return err
		}
		var file ManifestFile
		if err := json.NewDecoder(v.Reader(r.Key)).Decode(&file); err != nil {
			return err
		}
		for _, overlay := range byName[file.Name] {
			shadow := paged.Key{Space: paged.Shadow, Owner: owner, Seq: overlay.Seq, Ordinal: r.Ordinal}
			if err := b.Link(shadow, 0, overlay); err != nil {
				return err
			}
			ranges[overlay.Seq].Shadowed += uint64(max(0, file.Ref.SizeBytes))
		}
		after = r.Key
	}
}

func seedProtection(t *Tx, b *paged.Batch) error {
	rows, err := t.tx.Query(`SELECT json_extract(data,'$.name'),id,coalesce(json_extract(data,'$.registration_order'),0)
 FROM extensions ORDER BY rowid`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name, digest string
		var order uint64
		if err := rows.Scan(&name, &digest, &order); err != nil {
			return err
		}
		if err := IndexRegistration(b, name, digest, order); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	var writeErr error
	err = t.ProductionExtensionUses(time.Unix(0, -1<<63), func(digest string, at time.Time) {
		if writeErr == nil {
			writeErr = indexUse(b, digest, at)
		}
	})
	return errors.Join(err, writeErr)
}

// Remove the old piece before replacing its control record. Other pieces
// can still hold the same manifest, including unchanged siblings.
func removeSeedJobDemand(b *paged.Batch, owner uint64) error {
	key := paged.Key{Space: paged.JobSpec, Owner: owner, Seq: 1}
	r, err := b.View().Seek(key)
	if err == io.EOF || err == nil && r.Key != key {
		return nil
	}
	if err != nil {
		return err
	}
	var job PagedJob
	if err := json.NewDecoder(b.View().Reader(key)).Decode(&job); err != nil {
		return err
	}
	job.State = ""
	return indexDemandJob(b, &job)
}

// Replay can remove the most recent registration or production use.
// Subtract each old contribution from the shared root before rebuilding.
func refreshProtection(t *Tx, b *paged.Batch) error {
	v := b.View()
	cursor := paged.Key{Space: paged.Demand, Owner: DemandLatest}
	for {
		r, err := v.Seek(cursor)
		if err == io.EOF || err == nil && r.Space != paged.Demand {
			break
		}
		if err != nil {
			return err
		}
		var source DemandSource
		if err := json.NewDecoder(v.Reader(r.Key)).Decode(&source); err != nil {
			return err
		}
		if source.key(r.Owner) != r.Key {
			return paged.ErrCorrupt
		}
		if err := updateDemand(b, r.Owner, source, true); err != nil {
			return err
		}
		cursor = r.Key
	}
	if err := seedProtection(t, b); err != nil {
		return err
	}
	// A fresh conversion with no contributors has no root record.
	root := paged.Key{Space: paged.Demand}
	r, err := v.Seek(root)
	if err == io.EOF || err == nil && r.Key != root {
		return nil
	}
	if err != nil {
		return err
	}
	r, err = v.Next(root)
	if err == io.EOF || err == nil && r.Space != paged.Demand {
		return b.Delete(root)
	}
	return err
}

package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
)

// Column returns a stable handle without reading the cell.
func Column(table string, row int64, name string) paged.Key {
	return columnKey(table, row, slices.Index(sourceColumns(table), name))
}

// Share a text cell with both its secondary index and any retained change.
// No caller needs to materialize an id just to journal it.
func (t *PagedTx) linkText(table string, row int64, col int, src paged.Key) error {
	key := columnKey(table, row, col)
	v := t.b.View()
	rec, err := v.Seek(src)
	if err != nil || rec.Key != src {
		return errors.Join(err, paged.ErrMissing)
	}
	old, err := v.Seek(key)
	if err != nil && err != io.EOF {
		return err
	}
	if old.Key == key {
		if err := t.b.Delete(lookupKey(key, old.Digest)); err != nil {
			return err
		}
	}
	attr := int64(slices.Index(storageClasses, "text"))
	if err := t.b.Link(key, attr, src); err != nil {
		return err
	}
	return t.b.Link(lookupKey(key, rec.Digest), attr, key)
}

// FindID compares the target's actual bytes, including across long
// common prefixes. Each step examines at most one index entry.
func FindID(v *paged.View, table string, target paged.Key, c *paged.Cursor) (int64, bool, error) {
	rec, err := v.Seek(target)
	if err != nil || rec.Key != target {
		return 0, false, errors.Join(err, paged.ErrMissing)
	}
	first := lookupKey(columnKey(table, math.MinInt64, 1), rec.Digest)
	var candidate paged.Record
	if c.After == (paged.Key{}) {
		candidate, err = v.Seek(first)
	} else {
		candidate, err = v.Next(c.After)
	}
	if err == io.EOF || err == nil && (candidate.Space != first.Space || candidate.Owner != first.Owner || candidate.Seq != first.Seq) {
		return 0, true, nil
	}
	if err != nil {
		return 0, false, err
	}
	if rec.Digest == candidate.Digest && rec.Size == candidate.Size {
		order, done, err := v.Compare(target, candidate.Key, c)
		if err != nil || !done {
			return 0, false, err
		}
		if order == 0 {
			return int64(candidate.Ordinal ^ signBit), true, nil
		}
	}
	c.After = candidate.Key
	return 0, false, nil
}

// Leave room for six-byte escapes and the delivery envelope.
const ReceiverInlineLimit = paged.PageSize / 8

func ReceiverName(row int64, escaped bool) paged.Key {
	k := paged.Key{Space: paged.Receiver, Owner: uint64(row) ^ signBit}
	if escaped {
		k.Seq = 1
	}
	return k
}

func indexReceiver(b *paged.Batch, row int64, id string) error {
	_, name, ok := strings.Cut(id, "/")
	if !ok {
		return paged.ErrCorrupt
	}
	if err := b.Put(ReceiverName(row, false), 0, int64(len(name)), strings.NewReader(name)); err != nil {
		return err
	}
	escaped, _ := json.Marshal(name)
	escaped = escaped[1 : len(escaped)-1]
	return b.Put(ReceiverName(row, true), 0, int64(len(escaped)), bytes.NewReader(escaped))
}

// A long obligation separates the immutable JSON prefix and receiver
// target from the three scalars used to decide a retry.
type DeliveryControl struct {
	SubmittedAt time.Time
	Failures    int
	Receiver    string
}

func deliveryKey(row int64, part uint64) paged.Key {
	return paged.Key{Space: paged.Delivery, Owner: uint64(row) ^ signBit, Seq: part}
}

func DeliveryTarget(row int64) paged.Key { return deliveryKey(row, 1) }
func DeliveryPrefix(row int64) paged.Key { return deliveryKey(row, 2) }

func indexSubmission(b *paged.Batch, row int64) error {
	var d contract.SubmissionDelivery
	if err := json.NewDecoder(b.View().Reader(columnKey(SubmissionDeliveries, row, 2))).Decode(&d); err != nil {
		return err
	}
	target := d.Payload.Project + "/" + d.ReceiverName
	if err := b.Put(DeliveryTarget(row), 0, int64(len(target)), strings.NewReader(target)); err != nil {
		return err
	}
	meta := DeliveryControl{d.Payload.SubmittedAt, d.Outcome.Failures, d.Outcome.Receiver}
	d.Outcome = contract.WebhookOutcome{}
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	prefix := bytes.TrimSuffix(raw, []byte("{}}"))
	if err := b.Put(DeliveryPrefix(row), 0, int64(len(prefix)), bytes.NewReader(prefix)); err != nil {
		return err
	}
	return putDeliveryControl(b, row, meta)
}

func putDeliveryControl(b *paged.Batch, row int64, meta DeliveryControl) error {
	// An old registration digest with any other length cannot match.
	if len(meta.Receiver) != 16 {
		meta.Receiver = ""
	}
	raw, err := encodeControl(meta)
	if err != nil {
		return err
	}
	return b.Put(deliveryKey(row, 0), 0, int64(len(raw)), bytes.NewReader(raw))
}

func ReadSubmission(v *paged.View, row int64) (DeliveryControl, error) {
	var meta DeliveryControl
	var buf bytes.Buffer
	err := v.Copy(deliveryKey(row, 0), &buf)
	if err != nil {
		return meta, err
	}
	err = json.Unmarshal(buf.Bytes(), &meta)
	return meta, err
}

// Row numbers are stable throughout a private command. Creation cannot
// collide with an old obligation because the job ID was admitted first.
func (t *PagedTx) NewDelivery() (int64, error) { return t.newRow(SubmissionDeliveries) }

func (t *PagedTx) CreateDelivery(row int64, id, target paged.Key) error {
	if err := t.scalar(SubmissionDeliveries, row, 0, row); err != nil {
		return err
	}
	if err := t.scalar(SubmissionDeliveries, row, 1, id); err != nil {
		return err
	}
	return t.b.Link(DeliveryTarget(row), 0, target)
}

func (t *PagedTx) WriteDelivery(row int64, c *paged.Cursor, meta DeliveryControl, out contract.WebhookOutcome) (bool, error) {
	raw, err := encodeControl(out)
	if err != nil {
		return false, err
	}
	dest := paged.Key{Space: paged.Fragment, Owner: uint64(row) ^ signBit}
	done, err := t.b.Compose(c, dest, paged.Part{Key: DeliveryPrefix(row)}, paged.Part{Text: string(raw) + "}"})
	if !done || err != nil {
		return false, err
	}
	if err := t.b.Link(columnKey(SubmissionDeliveries, row, 2), int64(slices.Index(storageClasses, "blob")), dest); err != nil {
		return false, err
	}
	if err := t.b.Delete(dest); err != nil {
		return false, err
	}
	meta.Receiver, meta.Failures = out.Receiver, out.Failures
	if err := putDeliveryControl(t.b, row, meta); err != nil {
		return false, err
	}
	return true, t.change(SubmissionDeliveries, row, columnKey(SubmissionDeliveries, row, 1), "put")
}

func (t *PagedTx) DeleteDelivery(row int64) error {
	// The index retains the ID until the history row owns its own link.
	id := columnKey(SubmissionDeliveries, row, 1)
	saved := deliveryKey(row, 3)
	if err := t.b.Link(saved, 0, id); err != nil {
		return err
	}
	if err := t.remove(SubmissionDeliveries, row, saved); err != nil {
		return err
	}
	for i := range uint64(4) {
		k := deliveryKey(row, i)
		rec, err := t.b.View().Seek(k)
		if err == io.EOF || err == nil && rec.Key != k {
			continue // An older prune may already have removed this part.
		}
		if err != nil {
			return err
		}
		if err := t.b.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

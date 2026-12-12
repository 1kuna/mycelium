package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// Only strip trailing whitespace from structured JSON. Settings use the
// caller's exact bytes for retry identity. Reject exhaustion before growing
// the decoder buffer, independently of the wire format's admission limit.
type adminInput struct {
	in  command.Input
	raw []byte
}

func (a *adminInput) Write(p []byte) (int, error) {
	if isSubmission(a.in.Op) {
		fields := a.in.Lengths[0] + a.in.Lengths[command.RetryID]
		a.raw = append(a.raw, p[:min(uint64(len(p)), fields-uint64(len(a.raw)))]...)
		return len(p), nil
	}
	const budget = 32 * paged.PageSize
	n := min(len(p), budget-len(a.raw))
	if n < len(p) && (a.in.Op == command.SetSetting || len(bytes.Trim(p[n:], " \t\r\n")) != 0) {
		return 0, paged.ErrBusy
	}
	a.raw = append(a.raw, p[:n]...)
	return len(p), nil
}

func (a *adminInput) retryID() []byte {
	n := a.in.Lengths[0] + a.in.Lengths[1] + a.in.Lengths[2]
	return a.raw[n : n+a.in.Lengths[command.RetryID]]
}

type adminCommand struct {
	op       command.Op
	key      string
	semantic [32]byte
	result   json.RawMessage
	value    any
	files    []contract.FileRef
	event    command.Event
}

func isSubmission(op command.Op) bool {
	return op == command.Submit || op == command.SubmitNotify || op == command.QueueReplicas
}

func (a *adminCommand) close() {
	if s, ok := a.value.(*submissionInput); ok {
		s.close()
	}
}

func decodeAdminV1(ctx context.Context, in command.Input, raw []byte, spool io.Reader) (*adminCommand, error) {
	if isSubmission(in.Op) {
		return decodeSubmission(ctx, in, raw, spool)
	}
	first := string(raw[:in.Lengths[0]])
	second := string(raw[in.Lengths[0] : in.Lengths[0]+in.Lengths[1]])
	body := raw[in.Lengths[0]+in.Lengths[1]+in.Lengths[2]+in.Lengths[3]:]
	a := &adminCommand{op: in.Op, event: in.Event}
	decode := func(v any) error {
		dec := json.NewDecoder(bytes.NewReader(body))
		dec.DisallowUnknownFields()
		if err := dec.Decode(v); err != nil {
			return err
		}
		if dec.Decode(new(any)) != io.EOF {
			return command.ErrFormat
		}
		return nil
	}
	var method string
	var canonical any
	switch in.Op {
	case command.Cancel:
		a.key = first
		method, canonical = "cancel", first
	case command.CancelKey:
		var key struct {
			Project string `json:"project"`
			Key     string `json:"submission_key"`
		}
		if err := decode(&key); err != nil {
			return nil, err
		}
		if key.Project == "" || !keyPattern.MatchString(key.Key) {
			return nil, command.ErrFormat
		}
		a.value = store.Submission{Project: key.Project, Key: key.Key}
		method, canonical = "cancel-key", [2]string{key.Project, key.Key}
	case command.Pause:
		var r contract.PauseJobRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		a.key, a.value = first, r
		method, canonical = "pause", struct {
			ID      string
			Request contract.PauseJobRequest
		}{first, r}
	case command.Resume:
		var r contract.ResumeJobRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		a.key, a.value = first, r
		method, canonical = "resume", struct {
			ID      string
			Request contract.ResumeJobRequest
		}{first, r}
	case command.ResolveOpened:
		method, canonical = "resolve", in.Event
	case command.SetSetting:
		if _, err := settingChange(first, body); err != nil {
			return nil, err
		}
		h := sha256.New()
		fmt.Fprintf(h, "setting/%d/%s", len(first), first)
		h.Write(body)
		a.semantic = [32]byte(h.Sum(nil))
		a.key = first
		if len(body) > 0 {
			a.value = json.RawMessage(body)
		}
		return a, nil
	case command.SetReceiver:
		var r contract.Receiver
		if err := decode(&r); err != nil {
			return nil, err
		}
		if first == "" || second == "" || strings.Contains(first+second, "/") || r.URL == "" || !r.ValidSubscription() {
			return nil, command.ErrFormat
		}
		a.key = first + "/" + second
		r.Registration = ""
		a.value = r
		method, canonical = "receiver", struct {
			Key      string
			Receiver contract.Receiver
		}{a.key, r}
	case command.AddExtension:
		var in contract.Extension
		if err := decode(&in); err != nil {
			return nil, err
		}
		x, err := environment.Register(in)
		if err != nil {
			return nil, err
		}
		method, canonical = "add-extension", in
		// Recipe files are deterministic references into the registered
		// bundle. Keep that bundle once, including in the history row.
		for _, variant := range x.Variants {
			for _, name := range slices.Sorted(maps.Keys(variant.Environments)) {
				recipe := variant.Environments[name]
				recipe.Files = nil
				variant.Environments[name] = recipe
			}
		}
		a.key, a.value = x.Digest, x
		a.result, _ = json.Marshal(contract.ExtensionRegistration{OK: true})
		a.files = orderedExtensionFiles(x)
	case command.SetPolicy:
		var update contract.PolicyUpdate
		if err := decode(&update); err != nil {
			return nil, err
		}
		if update.ExpectedRevision == nil || *update.ExpectedRevision == math.MaxUint64 {
			return nil, command.ErrFormat
		}
		if _, err := parsePolicy([]byte(update.YAML)); err != nil {
			return nil, err
		}
		doc := store.PolicyDoc{Revision: *update.ExpectedRevision + 1, YAML: update.YAML}
		a.key, a.value = "policy", doc
		a.result, _ = json.Marshal(doc)
		method, canonical = "policy", update
	case command.SetParity, command.RemoveParity:
		var p contract.ParityApproval
		if err := decode(&p); err != nil {
			return nil, err
		}
		if p.Project == "" || p.Work == "" || p.Kind == "" || in.Op == command.SetParity && strings.TrimSpace(p.Evidence) == "" {
			return nil, command.ErrFormat
		}
		a.key = p.Project + "\x00" + p.Work + "\x00" + p.Kind
		method, canonical = "remove-parity", p
		if in.Op == command.SetParity {
			method, a.value = "set-parity", p
		}
	case command.RecordCompletionDelivery, command.RecordSubmissionDelivery:
		if in.Event.Attempt == 0 || in.Event.Revision != 0 || in.Event.Cutoff != 0 || in.Event.Success == 1 && in.Event.Phase != 0 {
			return nil, command.ErrFormat
		}
		method, canonical = "delivery", in.Event
	default:
		return nil, command.ErrFormat
	}
	data, err := json.Marshal(canonical)
	if err != nil {
		return nil, err
	}
	a.semantic = sha256.Sum256(append([]byte(method+"/"), data...))
	return a, nil
}

func orderedExtensionFiles(x contract.Extension) []contract.FileRef {
	var files []contract.FileRef
	add := func(assets contract.FileManifest, ref *contract.FileRef) {
		for _, name := range slices.Sorted(maps.Keys(assets)) {
			files = append(files, assets[name])
		}
		if ref != nil {
			files = append(files, *ref)
		}
	}
	add(x.Assets, x.FilesRef)
	for _, variant := range x.Variants {
		for _, name := range slices.Sorted(maps.Keys(variant.Environments)) {
			r := variant.Environments[name]
			add(r.Assets, r.FilesRef)
		}
	}
	return files
}

func derivedID(seed [32]byte, purpose string, ordinal uint64) string {
	h := sha256.New()
	h.Write(seed[:])
	h.Write([]byte(purpose))
	binary.Write(h, binary.BigEndian, ordinal)
	return hex.EncodeToString(h.Sum(nil)[:8])
}

func pagedRow(v *paged.View, table, id string, out any) (bool, error) {
	var data bytes.Buffer
	found, err := store.PagedGet(v, table, id, &data)
	if err != nil || !found {
		return false, err
	}
	return true, json.Unmarshal(data.Bytes(), out)
}

func writeRow(t *store.PagedTx, table, id string, value any, cols ...any) error {
	if value == nil {
		return t.Delete(table, id)
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return t.Put(table, id, int64(len(raw)), bytes.NewReader(raw), cols...)
}

func (a *adminCommand) apply(v *paged.View, t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	switch a.op {
	case command.Submit, command.SubmitNotify, command.QueueReplicas, command.Pause, command.Resume, command.Cancel, command.CancelKey, command.ResolveOpened:
		return a.jobs(v, t, c, f)
	case command.SetSetting:
		return true, writeRow(t, store.Settings, a.key, a.value)
	case command.SetParity, command.RemoveParity:
		return true, writeRow(t, store.Parity, a.key, a.value)
	case command.SetPolicy:
		var old store.PolicyDoc
		key, err := store.PagedData(v, store.Policies, a.key)
		if err == nil {
			if _, done, err := v.ReadMetadata(key, &c.Scan, "yaml", &old); err != nil || !done {
				return false, err
			}
		} else if !errors.Is(err, paged.ErrMissing) {
			return false, err
		}
		if old.Revision != a.value.(store.PolicyDoc).Revision-1 {
			return false, command.ErrConflict
		}
		return true, writeRow(t, store.Policies, a.key, a.value)
	case command.SetReceiver:
		r := a.value.(contract.Receiver)
		r.Registration = derivedID(f.Seed, "receiver", 0)
		matches, more, err := store.MatchNext(v, store.Receivers, c, [2]string{"registration", r.Registration})
		if err != nil {
			return false, err
		}
		if more {
			if matches != 0 {
				return false, command.ErrConflict
			}
			return false, nil
		}
		return true, writeRow(t, store.Receivers, a.key, r)
	case command.AddExtension:
		return a.register(v, t, c, f)
	case command.RecordCompletionDelivery, command.RecordSubmissionDelivery:
		err := a.delivery(v, t, c, time.Unix(0, f.Clock).UTC())
		return c.Scan.Offset == 0, err
	}
	return false, command.ErrFormat
}

func (a *adminCommand) register(v *paged.View, t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	x := a.value.(contract.Extension)
	const (
		scan      = 1
		files     = 2
		duplicate = 3
	)
	if c.Phase == duplicate {
		// The final scan may have spent the entire page budget. Finish
		// the receipt-only transaction in a fresh step.
		return true, nil
	}
	if c.Phase == scan {
		const (
			name = 1 << iota
			version
			digest
		)
		matches, more, err := store.MatchNext(v, store.Extensions, c, [2]string{"name", x.Name}, [2]string{"version", x.Version}, [2]string{"digest", x.Digest})
		if err != nil {
			return false, err
		}
		if !more {
			c.Phase = files
			return false, nil
		}
		if matches == name|version {
			return false, command.ErrConflict
		}
		if matches&digest != 0 {
			c.Phase = duplicate
		}
		return false, nil
	}
	if c.Ordinal < uint64(len(a.files)) {
		ref := a.files[c.Ordinal]
		c.Ordinal++
		if ref.SHA256 == "" {
			return false, nil
		}
		var file store.File
		found, err := pagedRow(v, store.Files, ref.SHA256, &file)
		at := time.Unix(0, f.Clock).UTC()
		if err != nil || found && !file.Seen.Before(at) {
			return false, err
		}
		return false, writeRow(t, store.Files, ref.SHA256, store.File{FileRef: ref, Seen: at}, f.Clock)
	}
	return true, writeRow(t, store.Extensions, x.Digest, store.RegisteredExtension{Extension: x, RegistrationOrder: f.Sequence + 1})
}

// The event identifies the exact obligation and registration observed
// before the POST. A replacement, retry or reused rowid makes it stale.
// Phase 0 is success, 1..3 are local failures and 100..999 HTTP statuses.
func (a *adminCommand) delivery(v *paged.View, t *store.PagedTx, c *paged.Cursor, now time.Time) error {
	event := a.event
	submission := a.op == command.RecordSubmissionDelivery
	table := store.CompletionDeliveries
	if submission {
		table = store.SubmissionDeliveries
	}
	read := func(name string) (string, error) {
		var raw bytes.Buffer
		err := store.CopyColumn(v, table, int64(event.Ordinal), name, &raw)
		return raw.String(), err
	}
	id, err := read("id")
	if errors.Is(err, paged.ErrMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	data, err := read("data")
	if err != nil {
		return err
	}
	var d contract.SubmissionDelivery
	var target, finished string
	if submission {
		if err := json.Unmarshal([]byte(data), &d); err != nil {
			return err
		}
		target = d.Payload.Project + "/" + d.ReceiverName
	} else {
		if err := json.Unmarshal([]byte(data), &d.Outcome); err != nil {
			return err
		}
		target, err = read("target")
		if err != nil {
			return err
		}
		finished, err = read("finished")
		if err != nil || finished == "" || d.Outcome.Delivered {
			return err
		}
	}
	receiver, digest, done, err := scanReceiver(v, c, target)
	if err != nil || !done {
		return err
	}
	if !submission && receiver.Event == contract.EventSubmitted {
		digest = ""
	}
	if event.Digest != deliveryBinding(id, data, target, finished, digest) || event.Attempt != uint64(d.Outcome.Failures)+1 {
		return nil
	}
	if submission && (event.Success == 1 || !now.Before(d.Payload.SubmittedAt.Add(contract.WebhookRetention))) {
		return t.Delete(table, id)
	}
	out := contract.WebhookOutcome{Delivered: true}
	if event.Success == 0 {
		failure, err := deliveryFailure(event.Phase)
		if err != nil {
			return err
		}
		n := 1
		if d.Outcome.Receiver == digest {
			if d.Outcome.Failures >= math.MaxInt32 {
				return command.ErrLimit
			}
			n = max(0, d.Outcome.Failures) + 1
		}
		at := now.Add(min(5*time.Second<<min(n-1, 10), time.Hour))
		out = contract.WebhookOutcome{Failures: n, Receiver: digest, RetryAt: &at, Error: failure}
	}
	if submission {
		d.Outcome = out
		return writeRow(t, table, id, d)
	}
	return writeRow(t, table, id, out, target, finished)
}

func deliveryBinding(id, data, target, finished, receiver string) [32]byte {
	h := sha256.New()
	for _, field := range []string{id, data, target, finished, receiver} {
		binary.Write(h, binary.BigEndian, uint64(len(field)))
		io.WriteString(h, field)
	}
	return [32]byte(h.Sum(nil))
}

func deliveryFailure(phase uint64) (string, error) {
	switch phase {
	case 1:
		return "receiver_not_registered", nil
	case 2:
		return "receiver_unreachable", nil
	case 3:
		return "webhook_payload_invalid", nil
	}
	if phase >= 100 && phase <= 999 {
		return fmt.Sprintf("receiver_http_%d", phase), nil
	}
	return "", command.ErrFormat
}

func scanReceiver(v *paged.View, c *paged.Cursor, target string) (contract.Receiver, string, bool, error) {
	var r contract.Receiver
	key, err := store.PagedData(v, store.Receivers, target)
	if errors.Is(err, paged.ErrMissing) {
		return r, "", true, nil
	}
	if err != nil {
		return r, "", false, err
	}
	h, done, err := v.ReadMetadata(key, &c.Scan, "url", &r)
	if err != nil || !done {
		return r, "", false, err
	}
	io.WriteString(h, "\x00"+r.Registration)
	return r, hex.EncodeToString(h.Sum(nil)[:8]), true, nil
}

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
	"reflect"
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
	fields := a.in.Lengths[0] + a.in.Lengths[1] + a.in.Lengths[2] + a.in.Lengths[command.RetryID]
	if streamedBody(a.in.Op) {
		a.raw = append(a.raw, p[:min(uint64(len(p)), fields-uint64(len(a.raw)))]...)
		return len(p), nil
	}
	// The field envelope is independent of structured body scratch.
	budget := 32*paged.PageSize + int(fields)
	n := min(len(p), budget-len(a.raw))
	if n < len(p) && (a.in.Op == command.SetSetting || len(bytes.Trim(p[n:], " \t\r\n")) != 0) {
		return 0, fmt.Errorf("%w: command input exceeds its budget", paged.ErrBusy)
	}
	a.raw = append(a.raw, p[:n]...)
	return len(p), nil
}

func (a *adminInput) retryID() []byte {
	n := a.in.Lengths[0] + a.in.Lengths[1] + a.in.Lengths[2]
	return a.raw[n : n+a.in.Lengths[command.RetryID]]
}

type adminCommand struct {
	returned               bool
	importedRecipes        map[contract.AttemptRef]observationRecipes
	importedRecipesPending bool

	control              *plannerState
	op                   command.Op
	key                  string
	literal, projectJSON string
	upload               *io.SectionReader
	uploadDigest         [32]byte
	stagingRoot          *contract.WorkerVersion
	stagingPage          *contract.StagingPage
	largeID              bool
	semantic             [32]byte
	result               json.RawMessage
	value                any
	files                []contract.FileRef
	outputs, kept        []string
	checkpoint           []string
	dependencies         map[uint64]contract.FileManifest // selected during this execution
	event                command.Event
	custodyBase          *custodyBase
	pipelineJobs         []pipelineDefinition
	pipelineEdits        []byte
	pipelineCascade      bool
	pipelineOutputs      contract.FileManifest
	planning             *planExecution
	finished             *finishedJobs // finished-job index at base
	base                 uint64
}

func streamedBody(op command.Op) bool {
	return isSubmission(op) || op == command.Pause || op == command.WorkerInventory
}

func isSubmission(op command.Op) bool {
	return op == command.Submit || op == command.SubmitNotify || op == command.QueueReplicas || op == command.Replicas
}

func (a *adminCommand) close() {
	if s, ok := a.value.(*submissionInput); ok {
		s.close()
	}
}

func decodeAdmin(ctx context.Context, in command.Input, raw []byte, spool *io.SectionReader) (*adminCommand, error) {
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
	case command.SetRelease, command.Invite, command.Redeem, command.ReconcileRelease:
		if in.Op == command.ReconcileRelease {
			if in.Event != (command.Event{Op: in.Op}) {
				return nil, command.ErrFormat
			}
		} else if len(body) > 1<<20 || !json.Valid(body) {
			return nil, command.ErrFormat
		}
		a.value = json.RawMessage(body)
		method, canonical = "install", []any{in.Op, sha256.Sum256(body)}
	case command.UploadMetadata, command.AppendUpload, command.RenewBlob, command.RenewResume, command.ProjectWheel, command.Preflight, command.UploadProgress, command.MoveFile, command.RestoreUpload:
		third := string(raw[in.Lengths[0]+in.Lengths[1] : in.Lengths[0]+in.Lengths[1]+in.Lengths[2]])
		return decodeFileInput(a, first, second, third, body)
	case command.Tick, command.MigrateCustody:
		if in.Event != (command.Event{Op: in.Op}) {
			return nil, command.ErrFormat
		}
		method, canonical = "startup-or-tick", in.Event
	case command.HealthPass:
		if in.Event != (command.Event{Op: in.Op}) {
			return nil, command.ErrFormat
		}
		method, canonical = "health-pass", in.Event
	case command.HealthResult:
		r := in.Event
		if r.Ordinal == 0 || r.Revision == 0 || r.Attempt == 0 || r.Phase > 1 || r.Cutoff != 0 || r.Digest != [32]byte{} {
			return nil, command.ErrFormat
		}
		method, canonical = "health-result", r
	case command.IssueEpoch, command.RetireEpoch, command.PruneReceipts, command.Prune:
		want := command.Event{Op: in.Op}
		if in.Op == command.IssueEpoch || in.Op == command.Prune {
			want.Cutoff = in.Event.Cutoff
		}
		if in.Op == command.Prune {
			want.Phase, want.Ordinal = in.Event.Phase, in.Event.Ordinal
			if want.Phase == pruneCheckpointPayloads {
				want.Digest = in.Event.Digest
				if want.Ordinal == 0 || want.Cutoff != 0 || want.Digest == [32]byte{} {
					return nil, command.ErrFormat
				}
			}
		}
		if in.Event != want || in.Op == command.Prune && !validPrunePhase(want.Phase) {
			return nil, command.ErrFormat
		}
		method, canonical = "maintenance", in.Event
	case command.RenewFileRetention:
		var batch fileRenewalBatch
		if err := decode(&batch); err != nil || in.Epoch != 0 || !batch.valid() {
			return nil, command.ErrFormat
		}
		method, canonical, a.value = "renew-file-retention", batch, batch
	case command.UpgradeFileSweep:
		var upgrade legacySweepUpgrade
		if err := decode(&upgrade); err != nil || in.Epoch != 0 || !upgrade.valid() {
			return nil, command.ErrFormat
		}
		method, canonical, a.value = "upgrade-file-sweep", upgrade, upgrade
	case command.SettleLegacyReplacement:
		var result legacyReplacementResult
		if err := decode(&result); err != nil || in.Epoch != 0 || !contract.ValidSHA(result.SHA) || result.Generation == removedGeneration {
			return nil, command.ErrFormat
		}
		method, canonical, a.value = "settle-legacy-replacement", result, result
	case command.CondemnFiles:
		var expiry fileExpiry
		if err := decode(&expiry); err != nil || in.Epoch != 0 || !expiry.valid() {
			return nil, command.ErrFormat
		}
		method, canonical, a.value = "condemn-files", expiry, expiry
	case command.FinishFileSweep:
		var batch reclaimedFiles
		if err := decode(&batch); err != nil || in.Epoch != 0 || !batch.valid() {
			return nil, command.ErrFormat
		}
		method, canonical, a.value = "unlink", batch, batch
	case command.FileStored, command.FileReused:
		var ref contract.FileRef
		if err := decode(&ref); err != nil || !ref.Valid() {
			return nil, command.ErrFormat
		}
		method, canonical, a.value = "file", []any{in.Op, ref}, ref
	case command.RecordStoreRefusal:
		miss := contract.CapacityMiss{Machine: first, Cause: contract.CapacityDisk, Refusal: second, Remedy: string(raw[in.Lengths[0]+in.Lengths[1] : in.Lengths[0]+in.Lengths[1]+in.Lengths[2]]), Bytes: in.RefusedBytes}
		method, canonical, a.value = "store-refusal", miss, miss
	case command.Leave:
		r := leaveRequest{Machine: first}
		if err := decode(&r); err != nil || first == "" {
			return nil, command.ErrFormat
		}
		method, canonical, a.value = "leave", []any{first, r.Now}, r
	case command.SetHostOff:
		var r contract.HostOff
		if err := decode(&r); err != nil || first == "" || r.Machine != "" && r.Machine != first {
			return nil, command.ErrFormat
		}
		r.Machine = first
		method, canonical, a.value = "host-off", r, r
	case command.Sleep:
		var r contract.SleepNotice
		if err := decode(&r); err != nil || r.Machine == "" || r.Session == "" {
			return nil, command.ErrFormat
		}
		method, canonical, a.value = "sleep", r, r
	case command.Plan:
		if in.Event != (command.Event{Op: command.Plan}) || in.Epoch != 0 {
			return nil, command.ErrFormat
		}
		method, canonical = "plan", in.Event
	case command.LoseMachine:
		if in.Event.Ordinal == 0 || in.Event.Cutoff == 0 || in.Event.Phase != 0 || in.Event.Attempt != 0 || in.Event.Success != 0 {
			return nil, command.ErrFormat
		}
		method, canonical, a.value = "lose-machine", in.Event, in.Event
	case command.WorkerInventory:
		// This body is the entire input, including any trailing padding.
		// Keep the spool for import, never a re-encoded copy of the report.
		if in.Epoch != 0 || len(raw) != 0 || spool == nil {
			return nil, command.ErrFormat
		}
		if spool.Size() > contract.WorkerEvidenceLimit {
			return nil, command.ErrLimit
		}
		var evidence inventoryUpload
		dec := json.NewDecoder(spool)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&evidence); err != nil {
			return nil, err
		}
		if dec.Decode(new(any)) != io.EOF {
			return nil, command.ErrFormat
		}
		if evidence.Page != nil {
			if spool.Size() > contract.StagingPageBytes || !evidence.Page.Valid() || !reflect.ValueOf(evidence.WorkerEvidence).IsZero() {
				return nil, command.ErrFormat
			}
			a.stagingPage = evidence.Page
		} else {
			if evidence.Machine == "" || evidence.Session == "" || evidence.Ledger == "" || evidence.StagingRoot != nil && evidence.BuildStaging != nil {
				return nil, command.ErrFormat
			}
			a.stagingRoot = evidence.StagingRoot
		}
		version := contract.WorkerVersion{Digest: hex.EncodeToString(in.Digest[:]), Bytes: spool.Size()}
		a.upload, a.uploadDigest = spool, in.Digest
		a.result, _ = json.Marshal(version)
		method, canonical, a.value = "inventory", version, version
	case command.AppendLogs:
		var batch contract.LogBatch
		if err := decode(&batch); err != nil {
			return nil, err
		}
		if in.Epoch != 0 || batch.Machine == "" || batch.Session == "" || len(batch.Chunks) == 0 {
			return nil, command.ErrFormat
		}
		reported := make(map[contract.AttemptRef]bool)
		for _, entry := range batch.Chunks {
			if reported[entry.Ref] {
				return nil, command.ErrFormat
			}
			reported[entry.Ref] = true
			span := entry.Span
			if entry.Text != "" || span == nil || span.Stream != "combined" || span.Count <= 0 || span.Count > contract.LogSpanLimit || span.Count != int64(len(span.Data)) || span.Offset < 0 || span.Offset > 1<<63-1-span.Count {
				return nil, command.ErrFormat
			}
		}
		method, canonical, a.value = "logs", batch, batch
	case command.Checkin:
		// This route is additive. Decode under the accepting release's
		// field set. The round, not the body, is its retry identity.
		if in.Lengths[command.Body]+contract.ControlFraming > contract.ControlBytes {
			return nil, command.ErrLimit
		}
		var report contract.Checkin
		if err := json.Unmarshal(body, &report); err != nil {
			return nil, err
		}
		if report.Evidence == nil && (len(report.BuildTimes) != 0 || len(report.Progress) != 0) {
			return nil, command.ErrFormat
		}
		if report.Incomplete && (report.Evidence != nil || report.LedgerComplete) {
			return nil, command.ErrFormat
		}
		a.value = report
		a.semantic = roundFence{Machine: report.Machine, Session: report.Session, Ledger: report.Ledger, Round: report.Round}.semantic()
		return a, nil
	case command.PipelinePull:
		var report contract.PipelinePull
		if err := decode(&report); err != nil {
			return nil, err
		}
		method, canonical, a.value = "pipeline-pull", report, report
	case command.PipelineSettle:
		var report contract.PipelineSettlement
		if err := decode(&report); err != nil {
			return nil, err
		}
		method, canonical, a.value = "pipeline-settle", report, report
	case command.Complete:
		var result contract.AttemptResult
		if err := decode(&result); err != nil {
			return nil, err
		}
		a.outputs = slices.Sorted(maps.Keys(result.Outputs))
		a.kept = slices.Sorted(maps.Keys(result.Kept))
		method, canonical, a.value = "complete", result, result
	case command.PublishCheckpoint:
		var publication contract.CheckpointPublication
		if err := decode(&publication); err != nil {
			return nil, err
		}
		a.checkpoint = slices.Sorted(maps.Keys(publication.Checkpoint.Files))
		method, canonical, a.value = "checkpoint", publication, publication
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
		project, _ := json.Marshal(key.Project)
		a.projectJSON = string(project)
		method, canonical = "cancel-key", [2]string{key.Project, key.Key}
	case command.Pause:
		check := sha256.New()
		check.Write(raw)
		meta, reason, err := paged.StringField(spool, check, "reason", 32*paged.PageSize)
		if err != nil {
			return nil, err
		}
		if [32]byte(check.Sum(nil)) != in.Digest {
			return nil, command.ErrIntegrity
		}
		body = meta
		var r contract.PauseJobRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		if reason == nil {
			return nil, fieldErr("job_pause_invalid", "reason", "pause requires a reason")
		}
		// The canonical reason is always the first request field. Stream
		// it between the same two quotes as the standalone encoder.
		data, err := json.Marshal(struct {
			ID      string
			Request contract.PauseJobRequest
		}{first, r})
		if err != nil {
			return nil, err
		}
		const start = `"reason":"`
		pos := bytes.Index(data, []byte(start))
		if pos < 0 {
			return nil, command.ErrFormat
		}
		pos += len(start)
		h, original := sha256.New(), sha256.New()
		h.Write([]byte("pause/"))
		h.Write(data[:pos])
		r.Reason, err = paged.CanonicalString(io.TeeReader(reason, original), h)
		if err != nil {
			return nil, err
		}
		h.Write(data[pos:])
		if reason.Size() > paged.PageSize/24 {
			a.upload, a.uploadDigest = reason, [32]byte(original.Sum(nil))
		} else {
			// Preserve whitespace exactly on a small inline pause.
			if err := json.NewDecoder(io.NewSectionReader(reason, 0, reason.Size())).Decode(&r.Reason); err != nil {
				return nil, err
			}
		}
		a.key, a.value, a.semantic = first, r, [32]byte(h.Sum(nil))
		return a, nil
	case command.AttachNotify:
		var r attachNotifyInput
		if err := decode(&r); err != nil {
			return nil, err
		}
		a.key, a.value = first, r
		method, canonical = "attach-notify", struct {
			ID      string
			Request attachNotifyInput
		}{first, r}
	case command.Reprioritize:
		var r contract.PriorityRequest
		if err := decode(&r); err != nil {
			return nil, err
		}
		a.key, a.value = first, r
		method, canonical = "priority", struct {
			ID      string
			Request contract.PriorityRequest
		}{first, r}
	case command.Resume:
		var r resumeInput
		if err := decode(&r); err != nil {
			return nil, err
		}
		if r.JobDigest == [32]byte{} && r.ExpiryRevision != 0 {
			return nil, command.ErrFormat
		}
		a.key, a.value = first, r
		method, canonical = "resume", struct {
			ID      string
			Request contract.ResumeJobRequest
		}{first, r.ResumeJobRequest}
	case command.ResolveOpened:
		method, canonical = "resolve", in.Event
	case command.ImportJobHistory:
		var batch retentionImport
		if err := decode(&batch); err != nil {
			return nil, err
		}
		if !batch.valid() {
			return nil, command.ErrFormat
		}
		a.value = batch
		method, canonical = "import-expiry-evidence", batch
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

// Finish a large row in separate, resumable transfers. The ordinary
// single-page path keeps the version-one effects for small commands.
const (
	stageKey = 10 + iota
	findKey
	stageData
	stageName
	stageEscapedName
)

func (a *adminCommand) write(t *store.PagedTx, c *paged.Cursor, table string, value any) (bool, error) {
	if c.Phase < stageKey {
		if value != nil {
			raw, err := json.Marshal(value)
			if err != nil {
				return false, err
			}
			if len(a.key) <= store.ReceiverInlineLimit && len(raw) <= paged.PageSize {
				return true, t.Put(table, a.key, int64(len(raw)), bytes.NewReader(raw))
			}
			a.literal = string(raw)
		} else if len(a.key) <= paged.PageSize {
			return true, t.Delete(table, a.key)
		}
		c.Phase, c.After = stageKey, paged.Key{}
		return false, nil
	}
	b := t.Batch()
	var row int64
	if err := c.LoadProgram(&row); err != nil {
		return false, err
	}
	switch c.Phase {
	case stageKey:
		done, err := b.Compose(c, bindingID, paged.Part{Text: a.key})
		if done {
			c.Phase++
		}
		return false, err
	case findKey:
		id, done, err := store.FindID(b.View(), table, bindingID, c)
		if err != nil || !done {
			return false, err
		}
		c.Phase++
		return false, c.SaveProgram(id)
	case stageData:
		var data paged.Key
		if value != nil {
			if a.literal == "" {
				raw, err := json.Marshal(value)
				if err != nil {
					return false, err
				}
				a.literal = string(raw)
			}
			data = bindingData
			done, err := b.Compose(c, data, paged.Part{Text: a.literal})
			if err != nil || !done {
				return false, err
			}
		}
		id, err := t.BindIndexed(table, row, bindingID, data)
		if err != nil {
			return false, err
		}
		if err := b.Delete(bindingID); err != nil {
			return false, err
		}
		if value != nil {
			if err := b.Delete(data); err != nil {
				return false, err
			}
		}
		if table != store.Receivers || len(a.key) <= store.ReceiverInlineLimit {
			return true, nil
		}
		c.Phase++
		return false, c.SaveProgram(id)
	case stageName, stageEscapedName:
		_, name, _ := strings.Cut(a.key, "/")
		escaped := c.Phase == stageEscapedName
		if escaped {
			quoted, _ := json.Marshal(name)
			name = string(quoted[1 : len(quoted)-1])
		}
		done, err := b.Compose(c, store.ReceiverName(row, escaped), paged.Part{Text: name})
		if done {
			c.Phase++
		}
		return escaped && done, err
	}
	return false, paged.ErrCorrupt
}

func (a *adminCommand) apply(v *paged.View, t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	switch a.op {
	case command.SetRelease, command.Invite, command.Redeem, command.ReconcileRelease:
		if a.value == nil {
			return true, nil
		}
		return a.write(t, c, store.Settings, a.value)
	case command.UploadMetadata, command.AppendUpload, command.RenewBlob, command.RenewResume, command.ProjectWheel, command.Preflight, command.UploadProgress, command.MoveFile, command.RestoreUpload:
		return a.applyFile(t, f)
	case command.PipelinePull, command.PipelineSettle:
		return a.applyPipeline(v, t, c, f)
	case command.Tick:
		return a.tick(t, c, f)
	case command.MigrateCustody:
		return a.migrateCustody(t, c)
	case command.HealthPass:
		return a.healthPass(t, c)
	case command.HealthResult:
		return a.healthResult(t, f)
	case command.IssueEpoch, command.RetireEpoch, command.PruneReceipts:
		return a.epoch(t, c, f)
	case command.Prune:
		return a.prune(v, t, c, f)
	case command.ImportJobHistory:
		return a.value.(retentionImport).apply(v, t, c, f)
	case command.UpgradeFileSweep:
		return a.value.(legacySweepUpgrade).apply(t, c, f)
	case command.SettleLegacyReplacement:
		return a.value.(legacyReplacementResult).apply(t, f)
	case command.CondemnFiles:
		return a.value.(fileExpiry).apply(t, c, f)
	case command.RenewFileRetention:
		return a.value.(fileRenewalBatch).apply(v, t, c)
	case command.FinishFileSweep:
		return a.value.(reclaimedFiles).apply(t, c)
	case command.RecordStoreRefusal:
		m := a.value.(contract.CapacityMiss)
		m.At = time.Unix(0, f.Clock).UTC()
		return true, appendPaged(t, store.CapacityMisses, m, m.At.UnixNano())
	case command.FileStored, command.FileReused:
		ref := a.value.(contract.FileRef)
		if a.op == command.FileStored {
			if err := replaceGeneration(t.Batch(), ref.SHA256, f.Sequence+1); err != nil {
				return false, err
			}
		} else {
			generation, err := reuseGeneration(v, ref.SHA256)
			if err != nil || generation != f.Generation || generation == removedGeneration {
				return false, errors.Join(err, command.ErrConflict)
			}
			a.result = json.RawMessage("true")
		}
		s := jobStep{req: a, v: v, tx: t, f: f, now: time.Unix(0, f.Clock).UTC()}
		return true, s.see(ref)
	case command.WorkerInventory:
		version := a.value.(contract.WorkerVersion)
		if c.Phase == 1 && (a.stagingRoot != nil || a.stagingPage != nil) {
			c.Phase++
			return false, a.checkStaging(v)
		}
		key := workerKey(workerEvidence, version.Digest)
		if a.stagingPage != nil {
			key = workerKey(workerStaging, version.Digest)
		}
		return t.Batch().Import(c, key, a.upload, a.uploadDigest)
	case command.AppendLogs:
		return a.appendLogs(v, t, c, f)
	case command.Leave, command.SetHostOff, command.Sleep, command.Checkin, command.Complete, command.PublishCheckpoint, command.LoseMachine:
		return a.custody(v, t, c, f)
	case command.Plan:
		return a.planning.apply(t, c, f)
	case command.Replicas, command.Submit, command.SubmitNotify, command.QueueReplicas, command.Pause, command.Resume, command.AttachNotify, command.Reprioritize, command.Cancel, command.CancelKey, command.ResolveOpened:
		return a.jobs(v, t, c, f)
	case command.SetSetting:
		return a.write(t, c, store.Settings, a.value)
	case command.SetParity, command.RemoveParity:
		done, err := a.write(t, c, store.Parity, a.value)
		if done && err == nil && a.returned && a.op == command.RemoveParity {
			err = putJSON(t.Batch(), parityGenerationKey, f.Sequence+1)
		}
		return done, err
	case command.SetPolicy:
		if c.Phase >= stageKey {
			return a.write(t, c, store.Policies, a.value)
		}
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
		return a.write(t, c, store.Policies, a.value)
	case command.SetReceiver:
		r := a.value.(contract.Receiver)
		r.Registration = derivedID(f.Seed, "receiver", 0)
		if c.Phase >= stageKey {
			return a.write(t, c, store.Receivers, r)
		}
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
		return a.write(t, c, store.Receivers, r)
	case command.AddExtension:
		return a.register(v, t, c, f)
	case command.RecordCompletionDelivery, command.RecordSubmissionDelivery:
		return a.delivery(v, t, c, time.Unix(0, f.Clock).UTC())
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
		if err := requireUnexpiredFile(v, ref.SHA256); err != nil {
			return false, err
		}
		var file store.File
		found, err := pagedRow(v, store.Files, ref.SHA256, &file)
		at := time.Unix(0, f.Clock).UTC()
		if err != nil || found && !file.Seen.Before(at) {
			return false, err
		}
		return false, writeRow(t, store.Files, ref.SHA256, store.File{FileRef: ref, Seen: at}, f.Clock)
	}
	done, err := a.write(t, c, store.Extensions, store.RegisteredExtension{Extension: x, RegistrationOrder: f.Sequence + 1})
	if done && err == nil {
		err = store.IndexRegistration(t.Batch(), x.Name, x.Digest, f.Sequence+1)
	}
	return done, err
}

// The event identifies the exact obligation and registration observed
// before the POST. A replacement, retry or reused rowid makes it stale.
// Phase 0 is success, 1..3 are local failures and 100..999 HTTP statuses.
type deliveryProgress struct {
	Phase    uint8
	Receiver int64
	Digest   [16]byte
	Failures int64
	Previous [16]byte
}

func (a *adminCommand) delivery(v *paged.View, t *store.PagedTx, c *paged.Cursor, now time.Time) (bool, error) {
	event := a.event
	row := int64(event.Ordinal)
	submission := a.op == command.RecordSubmissionDelivery
	table := store.CompletionDeliveries
	if submission {
		table = store.SubmissionDeliveries
	}
	id := store.Column(table, row, "id")
	data := store.Column(table, row, "data")
	first, err := v.Seek(id)
	if err == io.EOF || err == nil && first.Key != id {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	var progress deliveryProgress
	if err := c.LoadProgram(&progress); err != nil {
		return false, err
	}
	next := func() (bool, error) {
		progress.Phase++
		return false, c.SaveProgram(progress)
	}
	var outcome contract.WebhookOutcome
	var meta store.DeliveryControl
	var expiry time.Time
	var finished string
	var target paged.Part
	if submission {
		meta, err = store.ReadSubmission(v, row)
		if err != nil {
			return false, err
		}
		target.Key = store.DeliveryTarget(row)
		expiry = contract.SubmissionWebhook{SubmittedAt: meta.SubmittedAt}.Expires()
		outcome.Receiver, outcome.Failures = meta.Receiver, meta.Failures
	} else {
		target.Key = store.Column(table, row, "target")
		var buf bytes.Buffer
		if err := store.CopyColumn(v, table, row, "finished", &buf); err != nil {
			return false, err
		}
		finished = buf.String()
		if finished == "" {
			return true, nil
		}
		if progress.Phase == 0 {
			_, done, err := v.ReadMetadata(data, &c.Scan, "error", &outcome)
			if err != nil || !done {
				return false, err
			}
			if outcome.Delivered {
				return true, nil
			}
			progress.Failures = int64(outcome.Failures)
			copy(progress.Previous[:], outcome.Receiver)
		}
		outcome.Failures = int(progress.Failures)
		outcome.Receiver = strings.TrimRight(string(progress.Previous[:]), "\x00")
	}
	switch progress.Phase {
	case 0:
		return next()
	case 1:
		receiver, done, err := store.FindID(v, store.Receivers, target.Key, c)
		if err != nil || !done {
			return false, err
		}
		progress.Receiver = receiver
		return next()
	case 2:
		if progress.Receiver != 0 {
			r, digest, done, err := readReceiver(v, c, store.Column(store.Receivers, progress.Receiver, "data"))
			if err != nil || !done {
				return false, err
			}
			if submission || r.Event != contract.EventSubmitted {
				copy(progress.Digest[:], digest)
			}
		}
		return next()
	}
	digest := strings.TrimRight(string(progress.Digest[:]), "\x00")
	if progress.Phase == 3 {
		sum, done, err := v.HashFields(c, paged.Part{Key: id}, paged.Part{Key: data}, target, paged.Part{Text: finished}, paged.Part{Text: digest})
		if err != nil || !done {
			return false, err
		}
		if sum != event.Digest || event.Attempt != uint64(outcome.Failures)+1 {
			return true, nil
		}
		return next()
	}
	var failure string
	if event.Success == 0 {
		failure, err = deliveryFailure(event.Phase)
		if err != nil {
			return false, err
		}
		if outcome.Receiver == digest && outcome.Failures >= math.MaxInt32 {
			return false, command.ErrLimit
		}
	}
	out := outcome.AfterPost(now, digest, failure, expiry)
	if submission {
		if out.Settled() {
			return true, t.DeleteDelivery(row)
		}
		return t.WriteDelivery(row, c, meta, out)
	}
	var buf bytes.Buffer
	if err := v.Copy(id, &buf); err != nil {
		return false, err
	}
	return true, writeRow(t, table, buf.String(), out, target.Key, finished)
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
	case 4:
		return "receiver_destination_denied", nil
	}
	if phase >= 100 && phase <= 999 {
		return fmt.Sprintf("receiver_http_%d", phase), nil
	}
	return "", command.ErrFormat
}

func readReceiver(v *paged.View, c *paged.Cursor, key paged.Key) (contract.Receiver, string, bool, error) {
	var r contract.Receiver
	h, done, err := v.ReadMetadata(key, &c.Scan, "url", &r)
	if err != nil || !done {
		return r, "", false, err
	}
	io.WriteString(h, "\x00"+r.Registration)
	return r, hex.EncodeToString(h.Sum(nil)[:8]), true, nil
}

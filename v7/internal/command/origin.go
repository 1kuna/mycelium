// Package command stages versioned queue inputs. It has no dependency on
// the row-batch log, queue image, planner or storage callbacks.
package command

import (
	"errors"
	"io"
	"net/http"
	"strings"

	"mycelium/v7/contract"
)

// Op is a wire number. Each alternate HTTP spelling that changes the
// operation has its own tag, so no URL or transport headers need replay.
type Op uint16

const (
	Submit             Op = 1
	SubmitNotify       Op = 2
	Replicas           Op = 3
	QueueReplicas      Op = 4
	Cancel             Op = 5
	CancelKey          Op = 6
	Pause              Op = 7
	Resume             Op = 8
	AddExtension       Op = 9
	SetReceiver        Op = 10
	Leave              Op = 11
	SetHostOff         Op = 12
	SetPolicy          Op = 13
	SetParity          Op = 14
	RemoveParity       Op = 15
	SetSetting         Op = 16
	Checkin            Op = 17
	Complete           Op = 18
	PublishCheckpoint  Op = 19
	AppendLogs         Op = 20
	Sleep              Op = 21
	FileStored         Op = 22
	FileReused         Op = 23
	RecordStoreRefusal Op = 24
	Invite             Op = 25
	Redeem             Op = 26
	SetRelease         Op = 27
	UploadMetadata     Op = 28
	WorkerInventory    Op = 29
	AppendUpload       Op = 30
	RenewBlob          Op = 31
	RenewResume        Op = 32
	Preflight          Op = 33
	ProjectWheel       Op = 34
	Reprioritize       Op = 35
	ImportJobHistory   Op = 36
	AttachNotify       Op = 37
	WithdrawReplica    Op = 38

	// Fixed-size observations. A delivery or sweep result identifies one
	// committed obligation. The selected rows and retry state live at base.
	Tick                     Op = 40
	Plan                     Op = 41
	LoseMachine              Op = 42
	Prune                    Op = 43
	CondemnFiles             Op = 44
	FinishFileSweep          Op = 45
	RecordCompletionDelivery Op = 46
	RecordSubmissionDelivery Op = 47
	HealthPass               Op = 48
	HealthResult             Op = 49
	UploadProgress           Op = 50
	MoveFile                 Op = 51
	ResolveOpened            Op = 52
	MigrateCustody           Op = 53
	ReconcileRelease         Op = 54
	IssueEpoch               Op = 55
	RetireEpoch              Op = 56
	PruneReceipts            Op = 57
	TermBarrier              Op = 58
	Activate                 Op = 59
	ChangeVersion            Op = 60
	ChangeMembership         Op = 61
	Seal                     Op = 62
	RestoreUpload            Op = 63
	RenewFileRetention       Op = 64
	UpgradeFileSweep         Op = 65
	SettleLegacyReplacement  Op = 66
	PipelinePull             Op = 67
	PipelineSettle           Op = 68
)

var (
	ErrFormat    = errors.New("command: invalid or unsupported input")
	ErrLimit     = errors.New("command: input exceeds byte limit")
	ErrIntegrity = errors.New("command: checksum mismatch")
)

// The route columns are decoded path arguments or semantic header values.
// Direct callers use the same columns and supply a length-delimited body.
// An upload supplies metadata only, never the file reader.
type Request struct {
	Op                   Op
	First, Second, Third string
	RefusedBytes         uint64
	Epoch                uint64
	RetryID              string
	Body                 io.Reader
	Length               int64
}

// Events never take a body, receipt ID, arbitrary setting or selected rows.
// Times throughout the format are UTC Unix nanoseconds.
type Event struct {
	Op                                Op
	Ordinal, Revision, Phase, Attempt uint64
	Cutoff                            int64
	Success                           uint8    // 0 or 1, including on the wire
	Digest                            [32]byte // manifest, membership or generation binding
}

type shape uint8

const (
	body shape = 1 << iota
	first
	second
	third
	fixed
)

// Variable fields allowed by each producer. Internal events cannot be
// smuggled through the ordinary request path, including during recovery.
func (op Op) shape() shape {
	switch op {
	case Submit, Replicas, QueueReplicas, CancelKey, AddExtension, SetPolicy, PipelinePull, PipelineSettle,
		SetParity, RemoveParity, Checkin, Complete, PublishCheckpoint, AppendLogs,
		Sleep, FileStored, FileReused, Invite, Redeem, SetRelease, WorkerInventory, Preflight, ImportJobHistory, RenewFileRetention, CondemnFiles, FinishFileSweep, UpgradeFileSweep, SettleLegacyReplacement:
		return body
	case RenewBlob, RenewResume:
		return first
	case SubmitNotify, AttachNotify, Cancel, WithdrawReplica, Pause, Resume, Reprioritize, Leave, SetHostOff, SetSetting:
		return first | body
	case SetReceiver:
		return first | second | body
	case UploadMetadata, AppendUpload:
		return first | second
	case RecordStoreRefusal, ProjectWheel:
		return first | second | third
	case Tick, Plan, LoseMachine, Prune,
		RecordCompletionDelivery, RecordSubmissionDelivery, HealthPass, HealthResult,
		UploadProgress, MoveFile, ResolveOpened, MigrateCustody, ReconcileRelease,
		IssueEpoch, RetireEpoch, PruneReceipts, TermBarrier, Activate, ChangeVersion,
		ChangeMembership, Seal, RestoreUpload:
		return fixed
	}
	return 0
}

// A file callback adds a fixed verdict to the initiating input. In
// particular, a preflight refusal never serializes the manifest again.
func (op Op) allowsCallback(f Facts) bool {
	if f.Callback == RecordStoreRefusal {
		return op.refusalStage() != "" && f.StoreMachine != 0 && f.Remedy > 0 && int(f.Remedy) < len(remedies)
	}
	if f.StoreMachine != 0 || f.RefusedBytes != 0 || f.Remedy != 0 {
		return false
	}
	switch f.Callback {
	case 0:
		return true
	case FileReused:
		return op == RenewBlob || op == RenewResume
	case FileStored:
		return op == UploadMetadata || op == AppendUpload
	default:
		return false
	}
}

// Wire codes for the store's capacity decisions. Both an impossible upload
// and a temporary reservation conflict report zero refused bytes.
var remedies = [...]string{
	"",
	"Reduce the input or output size to fit above the file-store floor",
	"Wait for active uploads to release their reservations",
	"free",
}

func (op Op) refusalStage() string {
	switch op {
	case Preflight:
		return "preflight"
	case ProjectWheel, UploadMetadata:
		return "upload"
	case RestoreUpload:
		return "upload_restore"
	}
	return ""
}

// SetRefusal binds the store machine's committed ordinal and verdict to
// the original spool. A maintenance restore has no external input bytes.
func (f *Facts) SetRefusal(origin Op, machine uint64, stage, remedy string, n uint64) error {
	if machine == 0 || stage == "" || stage != origin.refusalStage() || remedy == "" {
		return ErrFormat
	}
	for code, text := range remedies {
		if remedy == text {
			f.Callback, f.StoreMachine, f.Remedy, f.RefusedBytes = RecordStoreRefusal, machine, uint8(code), n
			return nil
		}
	}
	return ErrFormat
}

// RefusalRequest restores the direct callback fields after resolving
// StoreMachine against the pinned base.
func (f Facts) RefusalRequest(origin Op, machine string) (Request, error) {
	if f.Callback != RecordStoreRefusal || !origin.allowsCallback(f) {
		return Request{}, ErrFormat
	}
	return Request{Op: RecordStoreRefusal, First: machine, Second: origin.refusalStage(),
		Third: remedies[f.Remedy], RefusedBytes: f.RefusedBytes}, nil
}

const wheelRoute = "PUT /api/files/project-wheels/{scope}/{hash}"

// CaptureHTTP receives the already matched route and authenticated retry
// identity. Call before JSON decoding, defaulting or queue lookups.
func CaptureHTTP(dst io.Writer, pattern string, r *http.Request, epoch uint64, id string) (Input, error) {
	req := Request{Epoch: epoch, RetryID: id, Body: r.Body, Length: r.ContentLength}
	switch pattern {
	case contract.RouteSubmit:
		req.Op = Submit
	case contract.RouteSubmitNotify:
		req.Op, req.First = SubmitNotify, r.Header.Get(contract.HeaderCompletionTarget)
	case contract.RouteReplicas:
		req.Op = Replicas
	case contract.RouteQueueReplicas:
		req.Op = QueueReplicas
	case contract.RouteCancel:
		req.Op, req.First = Cancel, r.PathValue("id")
	case contract.RouteWithdrawReplica:
		req.Op, req.First = WithdrawReplica, r.PathValue("id")
	case contract.RouteCancelKey:
		req.Op = CancelKey
	case contract.RouteAttachNotify:
		req.Op, req.First = AttachNotify, r.PathValue("id")
	case contract.RoutePriority:
		req.Op, req.First = Reprioritize, r.PathValue("id")
	case contract.RoutePause:
		req.Op, req.First = Pause, r.PathValue("id")
	case contract.RouteResume:
		req.Op, req.First = Resume, r.PathValue("id")
	case contract.RouteExtensionAdd:
		req.Op = AddExtension
	case contract.RouteReceiver:
		req.Op, req.First, req.Second = SetReceiver, r.PathValue("project"), r.PathValue("name")
	case contract.RouteCheckin:
		req.Op = Checkin
	case contract.RouteComplete:
		req.Op = Complete
	case contract.RoutePipelinePull:
		req.Op = PipelinePull
	case contract.RoutePipelineSettle:
		req.Op = PipelineSettle
	case contract.RouteCheckpoint:
		req.Op = PublishCheckpoint
	case contract.RouteLogBatch:
		req.Op = AppendLogs
	case contract.RouteEvidence:
		req.Op = WorkerInventory
	case contract.RouteSleep:
		req.Op = Sleep
	case contract.RouteLeave:
		req.Op, req.First = Leave, r.PathValue("id")
	case contract.RouteHostOff:
		req.Op, req.First = SetHostOff, r.PathValue("id")
	case contract.RoutePolicySet:
		req.Op = SetPolicy
	case contract.RouteParityAdd:
		req.Op = SetParity
	case contract.RouteParityDel:
		req.Op = RemoveParity
	case contract.RouteInvite:
		req.Op = Invite
	case contract.RouteRedeem:
		req.Op = Redeem
	case contract.RouteReleaseSet:
		req.Op = SetRelease
	case contract.RouteBlob, contract.RouteResumeFile:
		// ServeMux matches HEAD against the GET pattern.
		if r.Method != http.MethodHead {
			return Input{}, ErrFormat
		}
		req.Op, req.First = RenewBlob, r.PathValue("hash")
		if pattern == contract.RouteResumeFile {
			req.Op = RenewResume
		}
	case contract.RoutePreflight:
		req.Op = Preflight
	case wheelRoute:
		req.Body, req.Length = nil, 0
		req.Op, req.First, req.Second = ProjectWheel, r.PathValue("scope"), r.PathValue("hash")
		req.Third = r.Header.Get("Content-Length")
	case contract.RouteUploads:
		// The storage writer owns the PATCH stream. Keep its metadata
		// separate from the verified byte count and generation in Facts.
		req.Body, req.Length = nil, 0
		digest, ok := strings.CutPrefix(r.URL.Path, contract.RouteUploads)
		switch {
		case ok && digest == "" && r.Method == http.MethodPost:
			req.Op, req.First, req.Second = UploadMetadata, r.Header.Get("Upload-Metadata"), r.Header.Get("Upload-Length")
		case ok && digest != "" && r.Method == http.MethodPatch:
			req.Op, req.First, req.Second = AppendUpload, digest, r.Header.Get("Upload-Offset")
		default:
			return Input{}, ErrFormat
		}
	default:
		return Input{}, ErrFormat
	}
	return capture(dst, req, true)
}

package command

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

var choices = Facts{Executor: 1, Canonicalizer: 1, Index: 8, Term: 4, Clock: 123, OpenedAt: 100}

func roundTrip(t *testing.T, in Input, raw []byte) []byte {
	t.Helper()
	var wire, restored bytes.Buffer
	if err := in.Encode(&wire, bytes.NewReader(raw), choices); err != nil {
		t.Fatal(err)
	}
	r := len(raw)
	chunks := (r + chunkSize - 1) / chunkSize
	if wire.Len()+128 > r+1024+chunks*128 || wire.Len()+128 > MaxRecord {
		t.Fatalf("decision exceeds formula: %d for %d bytes", wire.Len(), r)
	}
	got, f, err := Decode(&restored, bytes.NewReader(wire.Bytes()))
	if err != nil || got != in || f != choices || !bytes.Equal(restored.Bytes(), raw) {
		t.Fatalf("changed input or choices: %v", err)
	}
	return wire.Bytes()
}

func TestCommandOrigins(t *testing.T) {
	for _, op := range []Op{Tick, Plan, LoseMachine, Prune, CondemnFiles, FinishFileSweep,
		RecordCompletionDelivery, RecordSubmissionDelivery, HealthPass, HealthResult, UploadProgress, MoveFile,
		ResolveOpened, MigrateCustody, ReconcileRelease, IssueEpoch, RetireEpoch, PruneReceipts,
		TermBarrier, Activate, ChangeVersion, ChangeMembership, Seal} {
		event := Event{Op: op, Ordinal: 11, Revision: 42, Cutoff: 99, Phase: 1, Attempt: 3, Success: 1}
		in, err := event.Input()
		if err != nil {
			t.Fatalf("event %d: %v", op, err)
		}
		roundTrip(t, in, nil)
		if _, err := Capture(io.Discard, Request{Op: op, Length: 1, Body: strings.NewReader("x")}); err == nil {
			t.Fatalf("event %d took selected state", op)
		}
	}
	for _, req := range []Request{
		{Op: SetSetting, First: healthSetting},
		{Op: Submit, First: "selected job"},
		{Op: RecordCompletionDelivery},
		{Op: Submit, RetryID: "anonymous"},
		{Op: Submit, Epoch: 1},
		{Op: Submit, Epoch: math.MaxUint64, RetryID: "overflow"},
		{Op: RecordStoreRefusal, Length: 1},
		{Op: Op(65535)},
	} {
		if _, err := Capture(io.Discard, req); err == nil {
			t.Fatalf("accepted forged origin %d", req.Op)
		}
	}
	for _, req := range []Request{
		{Op: SetSetting, First: "key"},
		{Op: FileStored}, {Op: FileReused}, {Op: WorkerInventory},
	} {
		var raw bytes.Buffer
		req.Body, req.Length = strings.NewReader("data"), 4
		in, err := Capture(&raw, req)
		if err != nil || raw.String() != req.First+req.Second+req.Third+"data" {
			t.Fatalf("direct input %d: %v", req.Op, err)
		}
		roundTrip(t, in, raw.Bytes())
	}
	var raw bytes.Buffer
	in, err := Capture(&raw, Request{Op: RecordStoreRefusal, First: "machine", Second: "stage", Third: "remedy", RefusedBytes: math.MaxUint64})
	if err != nil || raw.String() != "machinestageremedy" || in.RefusedBytes != math.MaxUint64 {
		t.Fatalf("store refusal: %v", err)
	}
	roundTrip(t, in, raw.Bytes())
}

func TestCommandUpload(t *testing.T) {
	for _, tc := range []struct {
		method, suffix, want string
		op                   Op
	}{
		{"POST", "", "sha256 YQ==42", UploadMetadata},
		{"PATCH", "digest", "digest17", AppendUpload},
	} {
		body := strings.NewReader("payload")
		req := httptest.NewRequest(tc.method, contract.RouteUploads+tc.suffix, body)
		req.Header.Set("Upload-Length", "42")
		req.Header.Set("Upload-Metadata", "sha256 YQ==")
		req.Header.Set("Upload-Offset", "17")
		var raw bytes.Buffer
		in, err := CaptureHTTP(&raw, contract.RouteUploads, req, 0, "")
		if err != nil || in.Op != tc.op || raw.String() != tc.want || body.Len() != len("payload") {
			t.Fatalf("upload metadata: %q %v", raw.String(), err)
		}
		roundTrip(t, in, raw.Bytes())
	}
}

func TestCommandHTTPRoutes(t *testing.T) {
	for _, tc := range []struct {
		pattern string
		op      Op
		fields  string
	}{
		{contract.RouteSubmit, Submit, ""}, {contract.RouteSubmitNotify, SubmitNotify, "target"},
		{contract.RouteReplicas, Replicas, ""}, {contract.RouteQueueReplicas, QueueReplicas, ""},
		{contract.RouteCancel, Cancel, "job"}, {contract.RouteCancelKey, CancelKey, ""},
		{contract.RoutePause, Pause, "job"}, {contract.RouteResume, Resume, "job"},
		{contract.RouteExtensionAdd, AddExtension, ""}, {contract.RouteReceiver, SetReceiver, "projectname"},
		{contract.RouteCheckin, Checkin, ""}, {contract.RouteSleep, Sleep, ""},
		{contract.RouteComplete, Complete, ""}, {contract.RouteCheckpoint, PublishCheckpoint, ""},
		{contract.RouteLogBatch, AppendLogs, ""}, {contract.RouteLeave, Leave, "job"},
		{contract.RouteHostOff, SetHostOff, "job"}, {contract.RoutePolicySet, SetPolicy, ""},
		{contract.RouteParityAdd, SetParity, ""}, {contract.RouteParityDel, RemoveParity, ""},
		{contract.RouteInvite, Invite, ""}, {contract.RouteRedeem, Redeem, ""}, {contract.RouteReleaseSet, SetRelease, ""},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			body := " { \"a\":\"<>&\\u0000\\u003e\" } "
			if tc.op == Cancel {
				body = ""
			}
			r := httptest.NewRequest("POST", "/", strings.NewReader(body))
			r.SetPathValue("id", "job")
			r.SetPathValue("project", "project")
			r.SetPathValue("name", "name")
			r.Header.Set(contract.HeaderCompletionTarget, "target")
			r.Header.Set("Authorization", "must never enter the spool")
			var raw bytes.Buffer
			in, err := CaptureHTTP(&raw, tc.pattern, r, 7, "retry")
			if err != nil || in.Op != tc.op || raw.String() != tc.fields+"retry"+body {
				t.Fatalf("wrong request bytes for %s: %q %v", tc.pattern, raw.String(), err)
			}
			roundTrip(t, in, raw.Bytes())
		})
	}
	if _, err := CaptureHTTP(io.Discard, "POST /unknown", httptest.NewRequest("POST", "/", nil), 0, ""); err == nil {
		t.Fatal("unknown HTTP route admitted")
	}
}

func TestCommandLengths(t *testing.T) {
	selector := strings.Repeat("a", 32)
	var selected bytes.Buffer
	pause, err := Capture(&selected, Request{Op: Pause, First: selector})
	if err != nil || selected.String() != selector {
		t.Fatalf("pause captured more than the selector: %v", err)
	}
	roundTrip(t, pause, selected.Bytes())
	for _, size := range []int{0, 1, Fragment - 1, Fragment, Fragment + 1, chunkSize - 1, chunkSize, chunkSize + 1} {
		data := bytes.Repeat([]byte{0xfe}, size)
		in, err := Capture(io.Discard, Request{Op: Submit, Length: int64(size), Body: bytes.NewReader(data)})
		if err != nil {
			t.Fatal(err)
		}
		roundTrip(t, in, data)
	}
	for _, req := range []Request{
		{Op: Submit, Length: -1},
		{Op: Submit, Length: MaxBody + 1},
		{Op: Submit, Length: math.MaxInt64},
		{Op: Submit, Length: 2, Body: strings.NewReader("x")},
		{Op: Submit, Length: 1, Body: strings.NewReader("xx")},
		{Op: SetReceiver, First: strings.Repeat("a", MaxFields), Second: "y"},
	} {
		if _, err := Capture(io.Discard, req); err == nil {
			t.Fatal("invalid length admitted")
		}
	}
	for _, widths := range [][5]uint64{
		{1, math.MaxUint64}, {MaxFields, 1}, {0, 0, 0, 0, MaxBody + 1}, {0, 0, 0, 0, math.MaxUint64},
	} {
		in := Input{Op: SetReceiver, Lengths: widths}
		if _, err := in.Size(); !errors.Is(err, ErrLimit) {
			t.Fatalf("overflow accepted: %v", widths)
		}
		if err := in.Encode(io.Discard, nil, choices); !errors.Is(err, ErrLimit) {
			t.Fatalf("proposal accepted invalid lengths: %v", err)
		}
	}
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func TestCommandFullEnvelope(t *testing.T) {
	req := httptest.NewRequest("PUT", "/", io.LimitReader(zeros{}, MaxBody))
	req.SetPathValue("project", strings.Repeat("p", MaxFields-2))
	req.SetPathValue("name", "n")
	raw, err := os.CreateTemp(t.TempDir(), "spool")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	in, err := CaptureHTTP(raw, contract.RouteReceiver, req, 1, "i")
	if err != nil {
		t.Fatal(err)
	}
	d, err := describe(in, choices)
	if err != nil || d.Chunks != 17 || d.Frames != 67 || d.Bytes+128 > MaxRecord || in.Lengths[Body] != MaxBody {
		t.Fatalf("invalid full envelope: %+v %v", d, err)
	}
	wire, err := os.CreateTemp(t.TempDir(), "record")
	if err != nil {
		t.Fatal(err)
	}
	defer wire.Close()
	if err := in.Encode(wire, io.NewSectionReader(raw, 0, math.MaxInt64), choices); err != nil {
		t.Fatal(err)
	}
	stat, err := wire.Stat()
	if err != nil || uint64(stat.Size()) != d.Bytes {
		t.Fatalf("wrong encoded length: %v", err)
	}
	got, _, err := Decode(io.Discard, io.NewSectionReader(wire, 0, math.MaxInt64))
	if err != nil || got != in {
		t.Fatalf("full envelope recovery: %v", err)
	}
	req = httptest.NewRequest("POST", "/", io.LimitReader(zeros{}, MaxBody+1))
	if _, err := CaptureHTTP(io.Discard, contract.RouteSubmit, req, 0, ""); !errors.Is(err, ErrLimit) {
		t.Fatalf("streamed one-over: %v", err)
	}
}

func TestCommandMalformed(t *testing.T) {
	data := bytes.Repeat([]byte{'x'}, Fragment+1)
	in, err := Capture(io.Discard, Request{Op: Submit, Length: int64(len(data)), Body: bytes.NewReader(data)})
	if err != nil {
		t.Fatal(err)
	}
	wire := roundTrip(t, in, data)
	reject := func(b []byte) {
		t.Helper()
		if _, _, err := Decode(io.Discard, bytes.NewReader(b)); err == nil {
			t.Fatal("malformed record admitted")
		}
	}
	reject(wire[:len(wire)-1])
	reject(append(bytes.Clone(wire), 0))
	reject([]byte(`{"Format":1,"Schema":1,"Effects":[]}`))
	d, err := describe(in, choices)
	if err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*descriptor){
		func(d *descriptor) { d.Format++ }, func(d *descriptor) { d.Facts.Executor++ },
		func(d *descriptor) { d.Facts.Canonicalizer++ }, func(d *descriptor) { d.Width++ },
		func(d *descriptor) { d.Chunks = math.MaxUint32 }, func(d *descriptor) { d.Frames++ },
		func(d *descriptor) { d.Bytes = math.MaxUint64 }, func(d *descriptor) { d.Input.Op = 999 },
		func(d *descriptor) { d.Input.Lengths[Body] = math.MaxUint64 }, func(d *descriptor) { d.Input.Digest[0] ^= 1 },
	} {
		bad := d
		mutate(&bad)
		b := bytes.Clone(wire)
		n, err := binary.Encode(b, binary.BigEndian, bad)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(b[:n])
		copy(b[n:], sum[:])
		reject(b)
	}
	for _, offset := range []int{int(d.Width) - 1, 0, 4, 8, 12, 16, 20, 24, 28, 32, len(wire) - 1} {
		if offset <= 32 {
			offset += int(d.Width)
		}
		bad := bytes.Clone(wire)
		bad[offset] ^= 1
		reject(bad)
	}
	data[0] ^= 1
	if err := in.Encode(io.Discard, bytes.NewReader(data), choices); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("changed spool accepted: %v", err)
	}
}

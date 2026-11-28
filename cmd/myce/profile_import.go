package main

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"mycelium/internal/myce"
)

type profileInputFailure struct {
	Code           string                 `json:"code"`
	Phase          string                 `json:"phase"`
	Input          string                 `json:"input"`
	Cause          string                 `json:"cause"`
	ElapsedSeconds float64                `json:"elapsed_seconds"`
	Transfer       *profileImportTransfer `json:"transfer,omitempty"`
	NextStep       string                 `json:"next_step"`
}

type profileImportTransfer struct {
	SizeBytes       int64  `json:"size_bytes"`
	ReadThrough     int64  `json:"read_through_bytes"`
	ConfirmedOffset *int64 `json:"confirmed_offset_bytes,omitempty"`
}

func (t *profileImportTransfer) observe(p myce.JobInputUploadProgress) {
	t.ReadThrough = max(t.ReadThrough, p.ReadThrough)
	if p.ConfirmedOffset != nil {
		t.ConfirmedOffset = p.ConfirmedOffset
	}
}

func redactProfileToken(text, token string) string {
	if token != "" {
		return strings.ReplaceAll(text, token, "[redacted]")
	}
	return text
}

func failProfileImport(out io.Writer, r *profileReceipt, receiptPath, token, phase, input string, started time.Time, transfer *profileImportTransfer, shared bool, cause error) error {
	failure := &profileInputFailure{
		Code: "input_import_failed", Phase: phase, Input: redactProfileToken(input, token),
		Cause: myce.ClientErrorCause(cause), ElapsedSeconds: time.Since(started).Seconds(), Transfer: transfer,
		NextStep: "intent retained; rerunning the same command resumes from the receipt without duplicating anything",
	}
	if r.SubmitUnconfirmed != "" {
		failure.NextStep += "; an earlier submission is still unconfirmed"
	}
	if shared {
		failure.NextStep += "; to bypass queue upload, use an immutable NAS copy with shared_inputs.NAME.nas relative to the worker's checkpoint root, verified sha256 and size_bytes; changing the profile requires a new key after reconciling any unconfirmed submission"
	}
	r.ImportFailure = failure

	exit, capacity := 69, ""
	var h *myce.HTTPError
	if errors.As(cause, &h) && (h.Code == "file_store_capacity" || h.Code == "project_file_store_quota") {
		r.RefusalCode, r.RefusalReason = h.Code, redactProfileToken(h.Message, token)
		exit, capacity = 75, "; "+r.RefusalCode+": "+r.RefusalReason
	}
	detail := fmt.Sprintf("operation=%s input=%q %s elapsed=%.3fs", failure.Phase, failure.Input, failure.Cause, failure.ElapsedSeconds)
	if transfer != nil {
		confirmed := "unknown"
		if transfer.ConfirmedOffset != nil {
			confirmed = fmt.Sprint(*transfer.ConfirmedOffset)
		}
		detail += fmt.Sprintf(" size=%d bytes client_read_through=%d bytes queue_confirmed_offset=%s", transfer.SizeBytes, transfer.ReadThrough, confirmed)
	}
	if err := saveProfileJSON(receiptPath, r); err != nil {
		return err
	}
	return profileFailure(out, r, exit, failure.Code+": "+detail+capacity+"; "+failure.NextStep)
}

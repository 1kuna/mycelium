package submission

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"mycelium/internal/myce"
)

type InputFailure struct {
	Code           string                    `json:"code"`
	Phase          string                    `json:"phase"`
	Input          string                    `json:"input"`
	Cause          string                    `json:"cause"`
	ElapsedSeconds float64                   `json:"elapsed_seconds"`
	Transfer       *myce.InputImportTransfer `json:"transfer,omitempty"`
	NextStep       string                    `json:"next_step"`
}

func redactToken(text, token string) string {
	if token != "" {
		return strings.ReplaceAll(text, token, "[redacted]")
	}
	return text
}

func failImport(r *Receipt, receiptPath, token string, progress myce.InputImportProgress, cause error) (*Receipt, error) {
	failure := &InputFailure{
		Code: "input_import_failed", Phase: progress.Phase, Input: redactToken(progress.Input, token),
		Cause: myce.ClientErrorCause(cause), ElapsedSeconds: time.Since(progress.Started).Seconds(), Transfer: progress.Transfer,
		NextStep: "intent retained; rerunning the same command resumes from the receipt without duplicating anything",
	}
	if r.SubmitUnconfirmed != "" {
		failure.NextStep += "; an earlier submission is still unconfirmed"
	}
	if progress.Shared {
		failure.NextStep += "; to bypass queue upload, use an immutable NAS copy declared as inputs.NAME: {nas: PATH, sha256, size_bytes}, with PATH relative to the worker's checkpoint root, verified sha256 and size_bytes; changing the entry requires a new key after reconciling any unconfirmed submission"
	}
	r.ImportFailure = failure

	exit, capacity := 69, ""
	var h *myce.HTTPError
	if errors.As(cause, &h) && (h.Code == "file_store_capacity" || h.Code == "project_file_store_quota") {
		r.RefusalCode, r.RefusalReason = h.Code, redactToken(h.Message, token)
		exit, capacity = 75, "; "+r.RefusalCode+": "+r.RefusalReason
	}
	detail := fmt.Sprintf("operation=%s input=%q %s elapsed=%.3fs", failure.Phase, failure.Input, failure.Cause, failure.ElapsedSeconds)
	if transfer := progress.Transfer; transfer != nil {
		confirmed := "unknown"
		if transfer.ConfirmedOffset != nil {
			confirmed = fmt.Sprint(*transfer.ConfirmedOffset)
		}
		detail += fmt.Sprintf(" size=%d bytes client_read_through=%d bytes queue_confirmed_offset=%s", transfer.SizeBytes, transfer.ReadThrough, confirmed)
	}
	if err := save(receiptPath, r); err != nil {
		return nil, err
	}
	return retained(r, exit, failure.Code+": "+detail+capacity+"; "+failure.NextStep)
}

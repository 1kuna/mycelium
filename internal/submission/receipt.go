package submission

import "mycelium/internal/myce"

type Receipt struct {
	PathDiagnostic    *myce.PathDiagnostic `json:"path_diagnostic,omitempty"`
	ImportFailure     *InputFailure        `json:"input_import_failure,omitempty"`
	SubmitUnconfirmed string               `json:"submission_unconfirmed,omitempty"`
	SubmissionReused  bool                 `json:"submission_reused"`
	Nonce             string               `json:"nonce"`
	Key               string               `json:"key"`
	Project           string               `json:"project"`
	Intent            string               `json:"intent"`
	JobID             string               `json:"job_id,omitempty"`
	Status            string               `json:"status"`
	FilesExpired      bool                 `json:"files_expired,omitempty"`
	RefusalCode       string               `json:"refusal_code,omitempty"`
	RefusalReason     string               `json:"refusal_reason,omitempty"`
	ResultReference   myce.FileManifest    `json:"result_reference,omitempty"`
	Spec              myce.Spec            `json:"spec"`
	Uploads           map[string]string    `json:"uploads"`
}

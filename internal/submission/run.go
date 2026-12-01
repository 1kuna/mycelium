// Package submission owns durable job intent and queue submission.
package submission

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

type Refusal struct {
	code   int
	reason string
}

func (e *Refusal) Error() string { return e.reason }
func (e *Refusal) ExitCode() int { return e.code }

func refuse(code int, reason string) error { return &Refusal{code, reason} }

func retained(receipt *Receipt, code int, reason string) (*Receipt, error) {
	return receipt, refuse(code, reason)
}

type Options struct {
	Root           string
	Profile        authoring.Profile
	Recipe         []byte
	Args           []string
	Inputs         map[string]string
	Key            string
	Authority      myce.ClientAuthority
	Address, Token string
	Overrides      authoring.SubmissionOverrides
}

// RunSource loads the selected authoring source before preparing its durable intent.
func RunSource(ctx context.Context, profile, adapter, entry string, options Options, notices io.Writer) (*Receipt, error) {
	var err error
	if profile != "" {
		options.Profile, options.Root, options.Recipe, err = authoring.ReadProfile(profile)
	} else {
		options.Profile, options.Root, options.Recipe, err = authoring.ReadAdapterEntry(adapter, entry, options.Overrides.Platform)
	}
	if err != nil {
		var invalid *authoring.InvalidProfile
		var platform *authoring.PlatformError
		if errors.As(err, &invalid) || errors.As(err, &platform) {
			return nil, refuse(64, err.Error())
		}
		return nil, err
	}
	return Run(ctx, options, notices)
}

// Run reconciles the durable intent and returns the receipt after acceptance.
// A typed failure can also return the receipt needed to resume later.
func Run(ctx context.Context, options Options, notices io.Writer) (*Receipt, error) {
	root, p := options.Root, options.Profile
	itemInputs, key := options.Inputs, options.Key
	address, token := options.Address, options.Token
	plan, err := authoring.PlanSubmission(ctx, root, p, options.Recipe, options.Args, itemInputs, options.Overrides, notices)
	if err != nil {
		return nil, err
	}
	p = plan.Profile
	receipts := filepath.Join(root, ".mycelium", "receipts")
	if err = os.MkdirAll(receipts, 0700); err != nil {
		return nil, err
	}
	// Serializing local profile preparation also protects identical generated keys.
	// Concurrent submissions from one checkout wait their turn (#1383).
	lock, err := WaitLock(ctx, filepath.Join(receipts, "submit.lock"), p.Deadline, profileHolderLabel(p, key), notices)
	if err != nil {
		return nil, err
	}
	defer func() {
		// Keep the flock inode: unlinking lets an existing waiter and a new
		// submitter lock different files. Clear the retired holder before unlock.
		_ = lock.Truncate(0)
		_ = lock.Close()
	}()
	stages, err := filepath.Glob(filepath.Join(receipts, ".prepare-*"))
	if err != nil {
		return nil, err
	}
	for _, stage := range stages {
		if err = myce.RemoveOwnedTree(stage); err != nil {
			return nil, err
		}
	}
	var r Receipt
	var dir string
	if key != "" {
		if !regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`).MatchString(key) {
			return nil, refuse(64, "profile_invalid: invalid submission key")
		}
		dir = filepath.Join(receipts, authoring.Digest([]string{p.Project, key}))
		err = ReadJSON(filepath.Join(dir, "receipt.json"), &r)
		if err == nil && r.Intent != plan.Intent {
			message := "submission_key_conflict: local intent differs; to recover this submission, repeat the original entry, arguments, inputs and overrides with the same --key"
			if r.Spec.Supersedes != "" {
				message += fmt.Sprintf(" and --supersedes %q from the saved receipt", r.Spec.Supersedes)
			} else if plan.Profile.Supersedes != "" {
				message += " without --supersedes, as in the saved receipt"
			}
			return nil, refuse(65, message+"; use a new --key to create another job")
		}
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
	}
	if r.Key == "" {
		key, err = plan.Identify(ctx, key)
		if err != nil {
			return nil, err
		}
		dir = filepath.Join(receipts, authoring.Digest([]string{p.Project, key}))
		err = ReadJSON(filepath.Join(dir, "receipt.json"), &r)
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
	}
	if r.Key == "" {
		stage, err := os.MkdirTemp(receipts, ".prepare-")
		if err != nil {
			return nil, err
		}
		defer myce.RemoveOwnedTree(stage)
		frozen, err := plan.Freeze(ctx, stage, key)
		if err != nil {
			return nil, err
		}
		if frozen.Extension != nil {
			if err = save(filepath.Join(stage, "extension.json"), frozen.Extension); err != nil {
				return nil, err
			}
		}
		r = Receipt{Key: key, Nonce: rand.Text(), Project: p.Project, Intent: plan.Intent, Status: "intent", Spec: frozen.Spec, Uploads: frozen.Uploads}
		if err = save(filepath.Join(stage, "receipt.json"), r); err != nil {
			return nil, err
		}
		if err = os.Rename(stage, dir); err != nil {
			return nil, err
		}
		parent, e := os.Open(receipts)
		if e != nil {
			return nil, e
		}
		err = parent.Sync()
		parent.Close()
		if err != nil {
			return nil, err
		}
	}
	if token == "" {
		token = os.Getenv("MYCE_TOKEN")
	}
	authority := options.Authority
	c, err := authority.Client(address, token)
	if err != nil {
		return retained(&r, 69, "queue_unavailable: cannot resolve queue authority; intent retained")
	}
	if c.HTTP != nil {
		defer c.HTTP.CloseIdleConnections()
	}
	replaying := r.JobID != ""
	if r.JobID == "" {
		receiptPath := filepath.Join(dir, "receipt.json")
		inputs := make(map[string]myce.StagedInput, len(r.Uploads))
		for name, file := range r.Uploads {
			inputs[name] = myce.StagedInput{
				Path: filepath.Join(dir, file), Name: profileStorageInputName(name, p, itemInputs),
				Ref: profileUploadRef(r.Spec, name), Shared: strings.HasPrefix(name, "shared/"),
			}
		}
		progress, err := c.ImportStagedInputs(ctx, r.Spec, inputs, profileInputNames(r, p, itemInputs), func(progress myce.InputImportProgress, cause error, delay time.Duration) {
			fmt.Fprintf(notices, "run: retrying input storage operation=%s input=%q %s; next attempt in %s; same intent retained\n", progress.Phase, redactProfileToken(progress.Input, c.Token), myce.ClientErrorCause(cause), delay)
		})
		if err != nil {
			return failProfileImport(&r, receiptPath, c.Token, progress, err)
		}
		ctx = myce.WithFileStoreSubmission(ctx, r.Spec)
		if r.ImportFailure != nil {
			// An earlier import failure is no longer current. Persist that
			// before any queue submission can leave an uncertain outcome.
			r.ImportFailure = nil
			if err = save(receiptPath, r); err != nil {
				return nil, err
			}
		}
		if r.Spec.Extension != "" {
			var e myce.Extension
			if err = ReadJSON(filepath.Join(dir, "extension.json"), &e); err != nil {
				return nil, err
			}
			var registration myce.ExtensionRegistration
			if err = c.Call(ctx, "POST", "/api/extensions", e, &registration); err != nil {
				return retained(&r, 69, "queue_unavailable: frozen adapter registration unconfirmed; intent retained")
			}
			for _, warning := range registration.Warnings {
				fmt.Fprintln(notices, "portability advisory: "+warning)
			}
		}
		j, e := c.Submit(ctx, r.Spec)
		if e != nil {
			var h *myce.HTTPError
			if errors.As(e, &h) && h.Code == "project_file_store_quota" {
				r.RefusalCode, r.RefusalReason = h.Code, redactProfileToken(h.Message, c.Token)
				if err = save(receiptPath, r); err != nil {
					return nil, err
				}
				return retained(&r, 75, r.RefusalCode+": "+r.RefusalReason)
			}
			overloaded := errors.As(e, &h) && (h.Status == 429 || h.Status >= 500)
			if errors.As(e, &h) && !overloaded {
				r.PathDiagnostic = h.PathDiagnostic
				r.RefusalCode, r.RefusalReason = h.Code, h.Message
				if c.Token != "" {
					r.RefusalReason = strings.ReplaceAll(r.RefusalReason, c.Token, "[redacted]")
				}
				if err = save(filepath.Join(dir, "receipt.json"), r); err != nil {
					return nil, err
				}
				if h.Code == "no_qualified_target" || h.Code == "job_environment_invalid" && h.PathDiagnostic != nil {
					return retained(&r, 78, r.RefusalCode+": "+r.RefusalReason)
				}
				return retained(&r, 65, "submission_rejected: "+r.RefusalCode+": "+r.RefusalReason)
			}
			// Name the cause (overload, stall, transport) so a timeout is not mistaken for an outage (#1016).
			r.SubmitUnconfirmed = myce.ClientErrorCause(e)
			if err = save(receiptPath, r); err != nil {
				return nil, err
			}
			return retained(&r, 69, "queue_unavailable: submission unconfirmed; retry the saved key (cause: "+r.SubmitUnconfirmed+")")
		}
		r.JobID, r.Status = j.ID, j.State
		for _, warning := range myce.CheckpointInputAdvisories(j) {
			fmt.Fprintln(notices, "checkpoint input advisory: "+warning)
		}
		r.SubmissionReused = j.SubmissionReused
		r.SubmitUnconfirmed = ""
		r.RefusalCode, r.RefusalReason = "", ""
		r.PathDiagnostic = nil
		if err = save(filepath.Join(dir, "receipt.json"), r); err != nil {
			return nil, err
		}
	}
	// The verified queue store owns these bytes after JobID is durable. Keep
	// only intent/hashes locally; an uncertain submission still retains uploads.
	if len(r.Uploads) > 0 {
		for _, file := range r.Uploads {
			if filepath.Base(file) != file {
				return nil, errors.New("invalid saved upload path")
			}
			if err = os.Remove(filepath.Join(dir, file)); err != nil && !os.IsNotExist(err) {
				return nil, err
			}
		}
		r.Uploads = nil
		if err = save(filepath.Join(dir, "receipt.json"), r); err != nil {
			return nil, err
		}
	}
	// The receipt records acceptance. Refresh it on replay to pick up a
	// terminal result and its current retention state.
	if replaying || r.Status == "succeeded" || r.Status == "failed" || r.Status == "cancelled" {
		current, err := c.GetJob(ctx, r.JobID)
		if err != nil {
			return retained(&r, 69, "queue_unavailable: retained job unavailable; receipt retained")
		}
		if target := myce.CompletionTarget(ctx); target != "" && (current.Completion == nil || current.Completion.WebhookTarget != target) {
			return retained(&r, 65, "completion_target_conflict: this submission key already belongs to a different completion binding")
		}
		if r.Status != current.State || r.FilesExpired != current.FilesExpired {
			r.Status, r.FilesExpired = current.State, current.FilesExpired
			if err = save(filepath.Join(dir, "receipt.json"), r); err != nil {
				return nil, err
			}
		}
		if r.FilesExpired {
			return retained(&r, 65, "result_expired: stored job files exceeded the queue retention window")
		}
	}
	return &r, nil
}

func profileUploadRef(s myce.Spec, name string) myce.FileRef {
	if s.PrepareSource {
		return s.StoredInputFiles()[name]
	}
	if input, ok := s.SharedInputs[strings.TrimPrefix(name, "shared/")]; strings.HasPrefix(name, "shared/") && ok {
		return myce.FileRef{SHA256: input.SHA256, SizeBytes: input.SizeBytes}
	}
	return s.Files[name]
}

// Receipt keys use hashed destinations for legacy profiles; report the authored
// input name rather than its frozen local filename or opaque storage key.
func profileStorageInputName(name string, p authoring.Profile, itemInputs map[string]string) string {
	name = strings.TrimPrefix(name, "files/")
	if name == ".myce-source.tar" {
		return "source"
	}
	for _, inputs := range []map[string]string{p.Inputs, itemInputs} {
		for dest := range inputs {
			if name == ".myce-inputs/"+authoring.Digest(dest) {
				return dest
			}
		}
	}
	return name
}
func profileInputNames(r Receipt, p authoring.Profile, itemInputs map[string]string) string {
	names := make([]string, 0, len(r.Spec.StoredInputFiles()))
	for name := range r.Spec.StoredInputFiles() {
		names = append(names, profileStorageInputName(name, p, itemInputs))
	}
	slices.Sort(names)
	return strings.Join(names, ", ")
}

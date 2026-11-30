package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

type profileReceipt struct {
	PendingNotification     *profileNotification `json:"pending_notification,omitempty"`
	PlacementDeliveryStatus string               `json:"placement_delivery_status,omitempty"`
	PathDiagnostic          *myce.PathDiagnostic `json:"path_diagnostic,omitempty"`
	ImportFailure           *profileInputFailure `json:"input_import_failure,omitempty"`
	SubmitUnconfirmed       string               `json:"submission_unconfirmed,omitempty"`
	SubmissionReused        bool                 `json:"submission_reused"`
	Nonce                   string               `json:"nonce"`
	ArmNonce                string               `json:"arm_nonce,omitempty"`
	Key                     string               `json:"key"`
	Project                 string               `json:"project"`
	Intent                  string               `json:"intent"`
	JobID                   string               `json:"job_id,omitempty"`
	Status                  string               `json:"status"`
	Observation             string               `json:"observation"`
	Delivery                string               `json:"delivery"`
	ObservationError        string               `json:"observation_error,omitempty"`
	DeliveryStatus          string               `json:"delivery_status,omitempty"`
	DeliveryID              string               `json:"delivery_id,omitempty"`
	FilesExpired            bool                 `json:"files_expired,omitempty"`
	RefusalCode             string               `json:"refusal_code,omitempty"`
	RefusalReason           string               `json:"refusal_reason,omitempty"`
	ResultReference         myce.FileManifest    `json:"result_reference,omitempty"`
	Spec                    myce.Spec            `json:"spec"`
	Uploads                 map[string]string    `json:"uploads"`
}

type profileObserver struct {
	Queue   string `json:"queue,omitempty"`
	Config  string `json:"config,omitempty"`
	Joining string `json:"joining,omitempty"`
	Notify  string `json:"notify,omitempty"`
}

var profileJSONSync = (*os.File).Sync

func saveProfileJSON(path string, value any) error {
	return saveAtomicProfileJSON(path, value, true)
}

// Diagnostic snapshots need atomic replacement, but are reconstructible. Arms,
// receipts and delivery acknowledgements retain file and directory durability.
func saveAtomicProfileJSON(path string, value any, durable bool) error {
	b, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".receipt-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	if durable {
		err = profileJSONSync(f)
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	if !durable {
		return nil
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return profileJSONSync(dir)
}
func readProfileJSON[T any](path string, value *T) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var next T
	if err := json.Unmarshal(b, &next); err != nil {
		return err
	}
	*value = next
	return nil
}

func profileLock(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// submitLockWait bounds waiting for another local submission's preparation
// when the caller set no deadline. The holder keeps the lock through source
// freezing, input upload and submit, so the bound leaves room for large
// uploads; it exists so a hung holder ends in a typed refusal, not a silent
// indefinite wait.
const submitLockWait = 30 * time.Minute

// submitLockPoll is how often a waiter retries the non-blocking lock; flock
// has no cancellable blocking form.
const submitLockPoll = 50 * time.Millisecond

func profileHolderLabel(p authoring.Profile, key string) string {
	label := "myce run pid " + strconv.Itoa(os.Getpid())
	if p.Name != "" {
		label += " (" + p.Name
		if key != "" {
			label += ", key " + key
		}
		label += ")"
	} else if key != "" {
		label += " (key " + key + ")"
	}
	return label
}

// waitSubmitLock takes the checkout's submission lock, waiting while another
// submission prepares. The wait ends at the earliest of the context deadline,
// the job deadline and submitLockWait; only then is the caller refused with
// submission_busy, naming the recorded holder.
func waitSubmitLock(ctx context.Context, path string, jobDeadline *time.Time, holder string, errOut io.Writer) (*os.File, error) {
	bound := time.Now().Add(submitLockWait)
	if d, ok := ctx.Deadline(); ok && d.Before(bound) {
		bound = d
	}
	if jobDeadline != nil && jobDeadline.Before(bound) {
		bound = *jobDeadline
	}
	announced := false
	for {
		lock, err := profileLock(path)
		if err == nil {
			// Record the holder for waiters; the lock is the fd's flock, not the bytes.
			if lock.Truncate(0) == nil {
				_, _ = lock.WriteAt([]byte(holder+" since "+time.Now().UTC().Format(time.RFC3339)), 0)
			}
			return lock, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, err
		}
		current := "another local submission"
		if b, e := os.ReadFile(path); e == nil && len(bytes.TrimSpace(b)) > 0 {
			current = string(bytes.TrimSpace(b))
		}
		remaining := time.Until(bound)
		if remaining <= 0 {
			return nil, waitError(75, "submission_busy: this checkout's submission lock is still held by "+current+"; retry once it finishes")
		}
		if !announced {
			fmt.Fprintf(errOut, "waiting for this checkout's submission lock, held by %s (up to %s)\n", current, remaining.Round(time.Second))
			announced = true
		}
		t := time.NewTimer(min(submitLockPoll, remaining))
		select {
		case <-ctx.Done():
			t.Stop()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, waitError(75, "submission_busy: this checkout's submission lock is still held by "+current+"; retry once it finishes")
			}
			return nil, ctx.Err()
		case <-t.C:
		}
	}
}

// Typed failures always print the recoverable receipt. Only explicit safe
// diagnostics may become the failure reason; raw transport errors stay local.
// Qualified-target and path refusals use the queue's sanitized diagnostics.
// Path refusals may echo caller-authored paths in this private receipt.
func profileFailure(out io.Writer, r *profileReceipt, code int, reason string) error {
	if r != nil {
		_ = json.NewEncoder(out).Encode(r)
	}
	return waitError(code, reason)
}

type profileOverrides = authoring.SubmissionOverrides

func runProfile(ctx context.Context, name string, args []string, itemInputs map[string]string, key, notify, config, joining, address, token string, out, errOut io.Writer, overrides ...profileOverrides) error {
	p, root, data, err := readProfile(name)
	if err != nil {
		return err
	}
	return runPreparedProfile(ctx, root, p, data, args, itemInputs, key, notify, config, joining, address, token, out, errOut, overrides...)
}

// readProfile locates, strictly decodes and validates a profile; run and
// spec check --resolve share it.
func readProfile(name string) (authoring.Profile, string, []byte, error) {
	profile, root, data, err := authoring.ReadProfile(name)
	var invalid *authoring.InvalidProfile
	if errors.As(err, &invalid) {
		err = &exitError{64, err}
	}
	return profile, root, data, err
}

func runPreparedProfile(ctx context.Context, root string, p authoring.Profile, data []byte, args []string, itemInputs map[string]string, key, notify, config, joining, address, token string, out, errOut io.Writer, overrides ...profileOverrides) error {
	var override profileOverrides
	if len(overrides) > 0 {
		override = overrides[0]
	}
	plan, err := authoring.PlanSubmission(ctx, root, p, data, args, itemInputs, override, errOut)
	if err != nil {
		return err
	}
	p = plan.Profile
	receipts := filepath.Join(root, ".mycelium", "receipts")
	if err = os.MkdirAll(receipts, 0700); err != nil {
		return err
	}
	// Serializing local profile preparation also protects identical generated keys.
	// Concurrent submissions from one checkout wait their turn (#1383).
	lock, err := waitSubmitLock(ctx, filepath.Join(receipts, "submit.lock"), p.Deadline, profileHolderLabel(p, key), errOut)
	if err != nil {
		return err
	}
	defer func() {
		// Keep the flock inode: unlinking lets an existing waiter and a new
		// submitter lock different files. Clear the retired holder before unlock.
		_ = lock.Truncate(0)
		_ = lock.Close()
	}()
	stages, err := filepath.Glob(filepath.Join(receipts, ".prepare-*"))
	if err != nil {
		return err
	}
	for _, stage := range stages {
		if err = myce.RemoveOwnedTree(stage); err != nil {
			return err
		}
	}
	var r profileReceipt
	var dir string
	if key != "" {
		if !regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`).MatchString(key) {
			return waitError(64, "profile_invalid: invalid submission key")
		}
		dir = filepath.Join(receipts, authoring.Digest([]string{p.Project, key}))
		err = readProfileJSON(filepath.Join(dir, "receipt.json"), &r)
		if err == nil && r.Intent != plan.Intent {
			return waitError(65, "submission_key_conflict: local intent differs; use a new key")
		}
		if err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	if r.Key == "" {
		key, err = plan.Identify(ctx, key)
		if err != nil {
			return err
		}
		dir = filepath.Join(receipts, authoring.Digest([]string{p.Project, key}))
		err = readProfileJSON(filepath.Join(dir, "receipt.json"), &r)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	if r.Key == "" {
		stage, err := os.MkdirTemp(receipts, ".prepare-")
		if err != nil {
			return err
		}
		defer myce.RemoveOwnedTree(stage)
		frozen, err := plan.Freeze(ctx, stage, key)
		if err != nil {
			return err
		}
		if frozen.Extension != nil {
			if err = saveProfileJSON(filepath.Join(stage, "extension.json"), frozen.Extension); err != nil {
				return err
			}
		}
		r = profileReceipt{Key: key, Nonce: rand.Text(), Project: p.Project, Intent: plan.Intent, Status: "intent", Observation: "not_armed", Delivery: "not_configured", Spec: frozen.Spec, Uploads: frozen.Uploads}
		if err = saveProfileJSON(filepath.Join(stage, "receipt.json"), r); err != nil {
			return err
		}
		if err = os.Rename(stage, dir); err != nil {
			return err
		}
		parent, e := os.Open(receipts)
		if e != nil {
			return e
		}
		err = parent.Sync()
		parent.Close()
		if err != nil {
			return err
		}
	}
	if token == "" {
		token = os.Getenv("MYCE_TOKEN")
	}
	authority := runAuthority{Config: config, Joining: joining}
	c, err := authority.client(address, token)
	if err != nil {
		return profileFailure(out, &r, 69, "queue_unavailable: cannot resolve queue authority; intent retained")
	}
	if c.HTTP != nil {
		defer c.HTTP.CloseIdleConnections()
	}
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
			fmt.Fprintf(errOut, "run: retrying input storage operation=%s input=%q %s; next attempt in %s; same intent retained\n", progress.Phase, redactProfileToken(progress.Input, c.Token), myce.ClientErrorCause(cause), delay)
		})
		if err != nil {
			return failProfileImport(out, &r, receiptPath, c.Token, progress, err)
		}
		ctx = myce.WithFileStoreSubmission(ctx, r.Spec)
		if r.ImportFailure != nil {
			// An earlier import failure is no longer current. Persist that
			// before any queue submission can leave an uncertain outcome.
			r.ImportFailure = nil
			if err = saveProfileJSON(receiptPath, r); err != nil {
				return err
			}
		}
		if r.Spec.Extension != "" {
			var e myce.Extension
			if err = readProfileJSON(filepath.Join(dir, "extension.json"), &e); err != nil {
				return err
			}
			var registration myce.ExtensionRegistration
			if err = c.Call(ctx, "POST", "/api/extensions", e, &registration); err != nil {
				return profileFailure(out, &r, 69, "queue_unavailable: frozen adapter registration unconfirmed; intent retained")
			}
			for _, warning := range registration.Warnings {
				fmt.Fprintln(errOut, "portability advisory: "+warning)
			}
		}
		j, e := c.Submit(ctx, r.Spec)
		if e != nil {
			var h *myce.HTTPError
			if errors.As(e, &h) && h.Code == "project_file_store_quota" {
				r.RefusalCode, r.RefusalReason = h.Code, redactProfileToken(h.Message, c.Token)
				if err = saveProfileJSON(receiptPath, r); err != nil {
					return err
				}
				return profileFailure(out, &r, 75, r.RefusalCode+": "+r.RefusalReason)
			}
			overloaded := errors.As(e, &h) && (h.Status == 429 || h.Status >= 500)
			if errors.As(e, &h) && !overloaded {
				r.PathDiagnostic = h.PathDiagnostic
				r.RefusalCode, r.RefusalReason = h.Code, h.Message
				if c.Token != "" {
					r.RefusalReason = strings.ReplaceAll(r.RefusalReason, c.Token, "[redacted]")
				}
				if err = saveProfileJSON(filepath.Join(dir, "receipt.json"), r); err != nil {
					return err
				}
				if h.Code == "no_qualified_target" || h.Code == "job_environment_invalid" && h.PathDiagnostic != nil {
					return profileFailure(out, &r, 78, r.RefusalCode+": "+r.RefusalReason)
				}
				return profileFailure(out, &r, 65, "submission_rejected: "+r.RefusalCode+": "+r.RefusalReason)
			}
			// Name the cause (overload, stall, transport) so a timeout is not mistaken for an outage (#1016).
			r.SubmitUnconfirmed = myce.ClientErrorCause(e)
			if err = saveProfileJSON(receiptPath, r); err != nil {
				return err
			}
			return profileFailure(out, &r, 69, "queue_unavailable: submission unconfirmed; retry the saved key (cause: "+r.SubmitUnconfirmed+")")
		}
		r.JobID, r.Status = j.ID, j.State
		for _, warning := range myce.CheckpointInputAdvisories(j) {
			fmt.Fprintln(errOut, "checkpoint input advisory: "+warning)
		}
		r.SubmissionReused = j.SubmissionReused
		r.SubmitUnconfirmed = ""
		r.RefusalCode, r.RefusalReason = "", ""
		r.PathDiagnostic = nil
		if err = saveProfileJSON(filepath.Join(dir, "receipt.json"), r); err != nil {
			return err
		}
	}
	// The verified queue store owns these bytes after JobID is durable. Keep
	// only intent/hashes locally; an uncertain submission still retains uploads.
	if len(r.Uploads) > 0 {
		for _, file := range r.Uploads {
			if filepath.Base(file) != file {
				return errors.New("invalid saved upload path")
			}
			if err = os.Remove(filepath.Join(dir, file)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
		r.Uploads = nil
		if err = saveProfileJSON(filepath.Join(dir, "receipt.json"), r); err != nil {
			return err
		}
	}
	// Receipts can outlive the store's recovery window. Refresh the retained
	// answer even when terminal notification was already delivered.
	if r.Status == "succeeded" || r.Status == "failed" || r.Status == "cancelled" {
		current, err := c.GetJob(ctx, r.JobID)
		if err != nil {
			return profileFailure(out, &r, 69, "queue_unavailable: retained job unavailable; terminal receipt retained")
		}
		r.Status, r.FilesExpired = current.State, current.FilesExpired
		if r.FilesExpired {
			if err = saveProfileJSON(filepath.Join(dir, "receipt.json"), r); err != nil {
				return err
			}
			return profileFailure(out, &r, 65, "result_expired: stored job files exceeded the queue retention window")
		}
	}
	if override.Foreground {
		return json.NewEncoder(out).Encode(r)
	}
	// Observer configuration is private caller state, never part of the job.
	observer := profileObserver{Queue: c.URL, Config: authority.Config, Joining: authority.Joining, Notify: notify}
	observerToken := ""
	if token != "" && authority.Joining == "" {
		// Direct credentials cannot be reopened from an installed authority.
		observerToken = c.Token
	}
	if err = armProfileObserver(ctx, dir, &r, observer, observerToken, errOut); err != nil {
		return profileFailure(out, &r, 74, "wakeup_not_armed: job retained; check notifier configuration and retry")
	}
	return json.NewEncoder(out).Encode(r)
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
func profileInputNames(r profileReceipt, p authoring.Profile, itemInputs map[string]string) string {
	names := make([]string, 0, len(r.Spec.StoredInputFiles()))
	for name := range r.Spec.StoredInputFiles() {
		names = append(names, profileStorageInputName(name, p, itemInputs))
	}
	slices.Sort(names)
	return strings.Join(names, ", ")
}

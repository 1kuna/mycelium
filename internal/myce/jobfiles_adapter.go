package myce

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/internal/jobfiles"
)

// These adapters project the existing queue records into jobfiles without
// changing their SQLite or worker-wire representation.

func (q *Queue) jobFileRetentionDeadline(j *Job) time.Time {
	retention := jobfiles.Retention{
		Age: q.jobFileRetention(j), FinishedAt: j.FinishedAt, Finished: terminal(j.State),
		HasFiles: hasJobFiles(j), Expired: j.FilesExpired,
		PendingCopy: deliveryPending(j) || checkpointMirrorsPending(j),
		PendingExit: j.Spec.localFirst() && attemptReleasePending(j),
	}
	return retention.Deadline(q.clock.Now())
}

func jobFilesTransfer(client Client, downloadContext ...context.Context) jobfiles.Transfer {
	transfer := jobfiles.Transfer{
		Request: func(ctx context.Context, method, path string, body io.Reader, headers map[string]string, size int64) (*http.Response, error) {
			return client.fileRequest(ctx, method, path, body, headers, size)
		},
		Error: func(response *http.Response, message string) error {
			return fileTransferError(response, message, client.clock().Now())
		},
	}
	if len(downloadContext) != 0 {
		ctx := downloadContext[0]
		transfer.DownloadHooks = jobfiles.DownloadHooks{
			Stage: func(stage string) func(error) {
				switch stage {
				case "headers":
					traceSharedInput(ctx, stage, "store")
					return stagingMeasure(ctx, stageBlobHeaders)
				case "write":
					traceSharedInput(ctx, stage, "cache")
					return stagingMeasure(ctx, stageDownload)
				case "sync":
					traceSharedInput(ctx, stage, "cache")
					return stagingMeasure(ctx, stageCachePublish)
				case "verify":
					traceSharedInput(ctx, stage, "cache")
					return stagingMeasure(ctx, stageVerify)
				default:
					traceSharedInput(ctx, stage, "cache")
					return func(error) {}
				}
			},
			Offset: func(offset int64) {
				if trace, ok := ctx.Value(sharedInputTraceKey{}).(*sharedInputTrace); ok {
					trace.mu.Lock()
					trace.detail.BytesCopied = offset
					trace.mu.Unlock()
				}
			},
			Read:  func(in io.Reader) io.Reader { return sharedInputReader{ctx, in, "store"} },
			Write: func(out io.Writer) io.Writer { return fileDownloadWriter{sharedInputWriter{ctx, out}} },
			Sync: func(sync func() error) error {
				if err := syncSharedInput(ctx, sync); err != nil {
					return errors.Join(errFileTransferLocal, tracedSharedError(ctx, err))
				}
				return nil
			},
		}
	}
	return transfer
}

func serveJobFileBlob(w http.ResponseWriter, r *http.Request, q *Queue, store jobfiles.Store, path string) {
	hash, meta := strings.CutSuffix(path, "/metadata")
	if err := q.authorizeScopedBlob(r.Context(), hash); err != nil {
		respond(w, nil, err)
		return
	}
	serveStoredJobFileBlob(w, r, q.files, store, hash, meta)
}

func serveStoredJobFileBlob(w http.ResponseWriter, r *http.Request, previous *FileStore, store jobfiles.Store, hash string, meta bool) {
	refresh := r.Method == http.MethodHead && requestScope(r.Context()) == nil
	if refresh {
		release, err := previous.publication.Protect(r.Context(), hash)
		if err != nil {
			respond(w, nil, err)
			return
		}
		defer release()
	}
	var err error
	if refresh && (r.Header.Get("X-Myce-Input-Claim") != "" || r.Header.Get("X-Myce-File-Attempt") != "") {
		r, err = fileStoreSubmissionRequest(r)
		if err == nil {
			err = previous.checkAttempt(r.Context())
		}
		if err != nil {
			respond(w, nil, err)
			return
		}
		ctx, err := previous.inputClaim(r.Context(), FileRef{SHA256: hash, SizeBytes: -1}, false)
		if err != nil {
			respond(w, nil, err)
			return
		}
		r = r.WithContext(ctx)
	}
	read := jobfiles.BlobRead{
		Store: store, Hash: hash, Metadata: meta, Refresh: refresh,
		Scoped: requestScope(r.Context()) != nil, Now: previous.clock.Now, Restore: previous.restoreMissing,
		Expired: func(ctx context.Context, hash string) bool {
			return previous.expired != nil && previous.expired(hash, ctx)
		},
		AcceptHead: func(ctx context.Context, ref jobfiles.Ref) error {
			if err := previous.checkAttempt(ctx); err != nil {
				return err
			}
			if r.Header.Get("X-Myce-Input-Claim") != "" {
				_, err := previous.inputClaim(ctx, FileRef(ref), true)
				return err
			}
			return nil
		},
		RefreshHead: func(ctx context.Context, ref jobfiles.Ref) error {
			return previous.refreshBlob(previous.blob(FileRef(ref)), ctx)
		},
		Sync: func() error { return previous.syncDir(filepath.Join(previous.root, "blobs")) },
		CommitHead: func(ctx context.Context, ref jobfiles.Ref) error {
			if r.Header.Get("X-Myce-Upload-Purpose") == fileImportUploadPurpose {
				return previous.recordUpload(ref.SHA256, fileImportUploadPurpose, false, ctx)
			}
			return nil
		},
		Error: func(w http.ResponseWriter, err error) { respond(w, nil, err) },
		StorageError: func(w http.ResponseWriter, operation string, err error) {
			reason := stagingErrorName(err)
			w.Header().Set("X-Myce-Error-Code", "file_blob_unavailable")
			w.Header().Set("X-Myce-Storage-Operation", operation)
			w.Header().Set("X-Myce-Storage-Error", reason)
			respond(w, nil, &HTTPError{Status: http.StatusServiceUnavailable, Code: "file_blob_unavailable", Message: "queue blob read failed: " + reason})
		},
	}
	read.ServeHTTP(w, r)
}

func jobFileGenerationStateLocked(q *Queue, j *Job, p checkpointPublication) (jobfiles.GenerationState, error) {
	_, live := q.fileGenerationCopy(j, p)
	view := jobfiles.GenerationView{FenceLive: live}
	if live {
		view.Migration = j.CheckpointMigration
		view.MigrationApplied = j.LegacyCheckpointLayout != ""
		view.Floor = checkpointResumeFloor(j)
		if accepted := bestFileCheckpoint(j); accepted != nil {
			value := jobFileGeneration(*accepted)
			view.Accepted = &value
		}
		for _, mirror := range j.CheckpointMirrors {
			if mirror.Delivery.Attempt == p.Attempt && mirror.Delivery.State != "verified" {
				value := jobFileGeneration(mirror.Checkpoint)
				view.Pending = &value
				break
			}
		}
	}
	state, err := view.State(jobFileGeneration(p.Checkpoint), p.Migration)
	switch {
	case errors.Is(err, jobfiles.ErrGenerationStale):
		return "", ErrStale
	case errors.Is(err, jobfiles.ErrGenerationConflict):
		return "", checkpointRefusal("checkpoint_generation_conflict", err.Error())
	case errors.Is(err, jobfiles.ErrGenerationInvalid):
		return "", checkpointRefusal("checkpoint_generation_invalid", err.Error())
	}
	return state, err
}

func publishJobFileGeneration(ctx context.Context, q *Queue, store jobfiles.Store, p checkpointPublication) error {
	q.mu.RLock()
	state, err := jobFileGenerationStateLocked(q, q.s.Jobs[p.ID], p)
	q.mu.RUnlock()
	if err != nil || state != jobfiles.GenerationUpload {
		return err
	}
	var seconds float64
	if len(p.Checkpoint.Files) != 0 {
		seconds, err = jobfiles.VerifyGeneration(ctx, jobFileGeneration(p.Checkpoint),
			func(ctx context.Context, ref jobfiles.Ref) (*os.File, error) {
				q.files.restoreMissing(ref.SHA256)
				return store.Open(ctx, ref)
			})
		if err != nil {
			return err
		}
		if err := q.files.syncDir(filepath.Join(q.files.root, "blobs")); err != nil {
			return err
		}
	}
	return q.updateRequest(ctx, func() error {
		j := q.touchJob(p.ID)
		state, err := jobFileGenerationStateLocked(q, j, p)
		if err != nil || state != jobfiles.GenerationUpload {
			return err
		}
		if runner := currentAttemptCopy(j); runner != nil && saveDuration(seconds) > 0 {
			runner.CheckpointSaveSeconds = seconds
		}
		if !q.fileCheckpoints && p.Checkpoint.Generation > 0 {
			return q.acceptCheckpointMirror(j, p)
		}
		q.recordFileGeneration(j, p)
		return nil
	}, nil)
}

func jobFileGeneration(save FileCheckpoint) jobfiles.Generation {
	return jobfiles.Generation{Number: save.Generation, Files: save.Files}
}

func publishJobFileMirror(j Job, dest string, open func(context.Context, jobfiles.Ref) (*os.File, error), progress func()) error {
	if j.Delivery != nil && deliveryDigest(j) != j.Delivery.ManifestSHA256 {
		return ErrStale
	}
	root, err := os.OpenRoot(dest)
	if err != nil {
		return err
	}
	defer root.Close()
	if j.Delivery != nil {
		if err := checkDeliveryDestination(root, dest, j.Delivery.DestinationID); err != nil {
			return err
		}
	}
	groups := map[string]FileManifest{}
	resume := j.Delivery != nil && j.Delivery.Kind == localFilesProtocol
	policy := asyncNAS + "/1"
	if resume {
		policy = localFilesProtocol
		groups[j.Spec.Outputs[generationMarker]] = j.OutputRefs
	} else {
		for name, ref := range j.OutputRefs {
			decl, ok := outputDeclarationFor(j.Spec.Outputs, name)
			if !ok {
				return ErrStale
			}
			prefix := j.Spec.Outputs[decl]
			if groups[prefix] == nil {
				groups[prefix] = FileManifest{}
			}
			groups[prefix][name] = ref
		}
	}
	for _, prefix := range slices.Sorted(maps.Keys(groups)) {
		files := groups[prefix]
		var receipt []byte
		receiptName := ""
		if j.Delivery != nil {
			receiptName = deliveryReceiptName
			receipt, err = json.Marshal(deliveryReceipt{
				DestinationID: j.Delivery.DestinationID, Execution: j.Delivery.Execution,
				Machine: j.Machine, Session: j.Session, Policy: policy,
				ManifestSHA256: j.Delivery.ManifestSHA256, Files: files,
			})
			if err != nil {
				return err
			}
		}
		base := filepath.Join(prefix, j.ID)
		attempt := strconv.Itoa(j.Attempt)
		mirror := jobfiles.Mirror{
			Path: filepath.Join(base, attempt), Stage: filepath.Join(base, ".delivery-"+attempt),
			ReceiptName: receiptName, Receipt: receipt, Files: files, Resume: resume,
			Open: open, SyncDir: syncDeliveryDirectory, Progress: progress,
		}
		if err := mirror.Publish(context.Background(), root); err != nil {
			var failed *jobfiles.ResultTransferError
			if j.Delivery == nil && errors.As(err, &failed) {
				name, _ := outputDeclarationFor(j.Spec.Outputs, failed.Name)
				return finalizationErrorFor("output_publication", name, err)
			}
			return err
		}
	}
	return nil
}

func jobFileUploads(q *Queue, store jobfiles.Store) jobfiles.Uploads {
	previous := q.files
	return jobfiles.Uploads{
		Store: store, Locks: previous.uploadLocker, Now: q.clock.Now, Protect: previous.publication.Protect,
		Authorize: func(ctx context.Context, ref jobfiles.Ref, allocate bool) (context.Context, error) {
			if err := previous.checkAttempt(ctx); err != nil {
				return ctx, err
			}
			return previous.uploadInputClaim(ctx, FileRef(ref), allocate)
		},
		Admit: func(ctx context.Context, ref jobfiles.Ref) (func(bool), error) {
			finish, err := previous.beginCreation(ctx, ref.SHA256)
			if err != nil {
				return nil, err
			}
			view := previous.snapshotCapacity(ctx)
			defer view.release()
			reserved, err := previous.admitCreation(ctx, view, FileRef(ref))
			if err != nil {
				finish()
				return nil, previous.explainRefusal(ctx, err)
			}
			return func(created bool) {
				defer finish()
				if created {
					previous.changed(ref.SHA256)
					previous.noteAllocation(ref.SHA256, uint64(ref.SizeBytes))
					previous.unidentifiedReserveAdmitted.Add(reserved)
				}
			}, nil
		},
		Record: func(ctx context.Context, ref jobfiles.Ref, purpose string, created bool) error {
			return previous.recordUpload(ref.SHA256, purpose, created, ctx)
		},
		Commit: func(ctx context.Context, ref jobfiles.Ref, purpose string) (http.Header, error) {
			previous.changed(ref.SHA256)
			if err := previous.publishUpload(ctx, ref.SHA256, purpose); err != nil {
				return nil, err
			}
			if purpose == jobInputUploadPurpose && ctx.Value(fileStoreAttemptKey{}) == nil {
				return http.Header{verifiedUploadHeader: {ref.SHA256}}, nil
			}
			return nil, nil
		},
		Error:         respondJobFileUpload,
		SyncDirectory: previous.syncDir,
		Link:          previous.linkUpload,
		ReportFailure: func(method, digest, operation string, status int, offset, length int64, err error) {
			log.Printf("event=file_upload method=%s upload=%s status=%d accepted_offset=%d length=%d operation=%s error_class=%s",
				method, digest, status, offset, length, operation, stagingErrorName(err))
		},
		ReadProgress: func(ctx context.Context) {
			if report, ok := ctx.Value(ioProgressKey{}).(func()); ok {
				report()
			}
		},
	}
}

func (a API) serveJobFilesUpload(w http.ResponseWriter, r *http.Request) {
	q := a.Queue
	if q.files == nil {
		respond(w, nil, sharedFileStoreUnready())
		return
	}
	request, err := fileStoreSubmissionRequest(r)
	if err != nil {
		respond(w, nil, reject("job_spec_invalid", err))
		return
	}
	jobFileUploads(q, jobfiles.Store{Dir: q.files.root}).ServeHTTP(w, request)
}

func (a API) serveJobFilesBlob(w http.ResponseWriter, r *http.Request, path string) {
	q := a.Queue
	if q.files == nil {
		respond(w, nil, sharedFileStoreUnready())
		return
	}
	if r.Method == http.MethodHead && requestScope(r.Context()) != nil &&
		(r.Header.Get("X-Myce-Input-Claim") != "" || r.Header.Get("X-Myce-File-Attempt") != "" || r.Header.Get("X-Myce-Upload-Purpose") != "") {
		respond(w, nil, queueScopeForbidden())
		return
	}
	serveJobFileBlob(w, r, q, jobfiles.Store{Dir: q.files.root}, path)
}

func (q *Queue) publishCurrentJobFileGeneration(ctx context.Context, store *FileStore, p checkpointPublication) error {
	if store == nil {
		return sharedFileStoreUnready()
	}
	return publishJobFileGeneration(ctx, q, jobfiles.Store{Dir: store.root}, p)
}

func publishOutputDelivery(j Job, previous *FileStore, root string, progress func()) error {
	if previous == nil {
		return ErrStale
	}
	store := jobfiles.Store{Dir: previous.root}
	return publishJobFileMirror(j, root, func(ctx context.Context, ref jobfiles.Ref) (*os.File, error) {
		previous.restoreMissing(ref.SHA256)
		return store.Open(ctx, ref)
	}, progress)
}

func respondJobFileUpload(w http.ResponseWriter, err error) {
	status, code := 0, ""
	final, callback := jobfiles.UploadCallbackFailure(err)
	var api *HTTPError
	if callback && !(errors.As(err, &api) && api.Code == "queue_stopping") {
		status, code = http.StatusInternalServerError, "file_upload_unavailable"
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			if final {
				status = http.StatusServiceUnavailable
			} else {
				status, code = http.StatusRequestTimeout, "file_upload_interrupted"
			}
		}
	} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		status, code = http.StatusRequestTimeout, "file_upload_interrupted"
	} else if errors.As(err, &api) {
		code = api.Code
	} else if errors.Is(err, ErrStale) {
		code = "request_stale"
	}
	if code != "" {
		w.Header().Set("X-Myce-Error-Code", code)
	}
	if status != 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		message := "upload storage unavailable"
		if code == "file_upload_interrupted" {
			message = "upload request interrupted"
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "error": message})
		return
	}
	respond(w, nil, err)
}

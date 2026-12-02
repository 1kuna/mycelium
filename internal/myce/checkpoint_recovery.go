package myce

func unstartedPayload(j *Job) bool {
	e := j.ExecutionEvidence
	return j.StartedAt == nil && e != nil && e.Attempt == j.Attempt &&
		e.Main == executionNotStarted && e.Sidecars == executionNotStarted
}

func checkpointPreparationInfrastructure(j *Job) bool {
	c := j.ExecutionCause
	return c != nil && c.Operation == "checkpoint" && unstartedPayload(j) &&
		(c.Class == checkpointQueueUnavailable || c.Class == "file_store_capacity" || c.Class == "connection_refused")
}

// Older workers reported a rejected NAS migration upload as checkpoint/io_error.
// Limit that ambiguous legacy cause to a migration with a recorded NAS floor.
func recoverableFailedCheckpoint(j *Job) bool {
	if j.State != "failed" || cancelled(j) || !j.Spec.Resumable || !unstartedPayload(j) ||
		j.ExecutionCause == nil || j.CheckpointExpired != nil {
		return false
	}
	legacyNAS := !j.FileTransport && j.Checkpoint != "" && checkpointResumeFloor(j) > 0
	save := bestFileCheckpoint(j)
	storedFiles := j.FileTransport && save != nil && save.Generation > 0 &&
		(j.FileReclamation == nil || !j.FileReclamation.LegacyCheckpointsExpired) &&
		(!j.Spec.localFirst() || !j.FilesExpired)
	if !legacyNAS && !storedFiles {
		return false
	}
	if checkpointPreparationInfrastructure(j) {
		return true
	}
	c := j.ExecutionCause
	switch c.Operation {
	case "checkpoint":
		return c.Class == "timeout" || c.Class == "io_error" && legacyNAS && j.CheckpointMigration
	case "start_authorization", "start_handoff":
		return c.Class == "control_unreachable" || c.Class == "connection_refused"
	}
	return false
}

func (q *Queue) reopenFailedCheckpoint(j *Job) {
	q.resumeJob(j)
	j.Machine, j.Session = "", ""
	j.FinishedAt, j.AssignedAt = nil, nil
	j.WaitingSince = q.clock.Now()
	j.FilesExpired, j.FileReclamation = false, nil
}

func (q *Queue) pauseExhaustedCheckpointRetry(j *Job) bool {
	if !checkpointPreparationInfrastructure(j) {
		return false
	}
	j.StopAt = nil
	q.pauseJob(j, JobPause{Reason: "checkpoint preparation infrastructure retries exhausted; resume after recovery"})
	return true
}

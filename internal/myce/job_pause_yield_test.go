package myce

func yieldRequest(j *Job) PauseJobRequest {
	attempt := j.Attempt
	return PauseJobRequest{Reason: "free capacity", Project: j.Spec.Project, Yield: true, IfAttempt: &attempt}
}

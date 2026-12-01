package myce

func keyedSpec() Spec {
	s := spec("production")
	s.SubmissionKey = "stable-key"
	s.Run.Env = map[string]string{"a": "one", "b": "two"}
	s.AllowedMachines = []string{"one", "two"}
	return s
}

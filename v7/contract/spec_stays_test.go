package contract

import (
	"strings"
	"testing"
)

// One answer says whether a job can be frozen whole and moved.
func TestWhatKeepsAJobWhereItRuns(t *testing.T) {
	for want, set := range map[string]func(s *Spec, l *Launch) string{
		"":                 func(s *Spec, l *Launch) string { return "" },
		"production":       func(s *Spec, l *Launch) string { s.Class = "production"; return "" },
		"must not outlive": func(s *Spec, l *Launch) string { l.WorkerData = WorkerDataEphemeral; return "" },
		"saves of its own": func(s *Spec, l *Launch) string { s.Resumable = true; return "" },
		"unsandboxed":      func(s *Spec, l *Launch) string { l.Variant.Isolation = "unsandboxed"; return "" },
		"GPU":              func(s *Spec, l *Launch) string { l.Devices = []string{"cuda:0"}; return "" },
		"network":          func(s *Spec, l *Launch) string { l.Variant.Network = true; return "" },
		"sidecar":          func(s *Spec, l *Launch) string { l.Variant.Sidecars = true; return "" },
		"extension":        func(s *Spec, l *Launch) string { l.Check = true; return "" },
		"rebuilt form":     func(s *Spec, l *Launch) string { l.Variant.Form = &Form{}; return "" },
		"io_uring":         func(s *Spec, l *Launch) string { return "it uses io_uring" },
	} {
		s, l := &Spec{}, &Launch{}
		if got := s.Stays(l, set(s, l)); (got == "") != (want == "") || !strings.Contains(got, want) {
			t.Errorf("want %q, got %q", want, got)
		}
	}
}

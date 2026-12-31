package api

import (
	"log"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
)

type submissionIdentity struct {
	Project string `json:"project"`
	Key     string `json:"submission_key"`
}

type submissionRefusal struct {
	identity submissionIdentity
	err      *contract.APIError
}

type refusalGroup struct {
	project, code, field string
}

type refusalWindow struct {
	logged     time.Time
	suppressed uint64
}

type submissionRefusals struct {
	mu       sync.Mutex
	groups   map[refusalGroup]refusalWindow
	nextTrim time.Time
}

// count returns zero when the log line is suppressed. The next line for the
// group counts this refusal and those suppressed since its last line.
func (s *submissionRefusals) count(group refusalGroup, now time.Time) uint64 {
	const interval = time.Minute
	const maxGroups = 4096
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.groups == nil {
		s.groups = make(map[refusalGroup]refusalWindow)
	}
	if !now.Before(s.nextTrim) {
		for key, window := range s.groups {
			if now.Sub(window.logged) >= 2*interval {
				delete(s.groups, key)
			}
		}
		s.nextTrim = now.Add(interval)
	}
	window, found := s.groups[group]
	if found && now.Sub(window.logged) < interval {
		window.suppressed++
		s.groups[group] = window
		return 0
	}
	// Request fields are untrusted, so bound the number of groups retained.
	if !found && len(s.groups) >= maxGroups {
		return 0
	}
	s.groups[group] = refusalWindow{logged: now}
	return window.suppressed + 1
}

func (s *server) logSubmissionRefusal(r *submissionRefusal) {
	const maxValueBytes = 128
	clean := func(value string) string {
		if s.o.Token != "" {
			value = strings.ReplaceAll(value, s.o.Token, "[fleet token]")
		}
		return strings.Clone(value[:min(len(value), maxValueBytes)])
	}
	group := refusalGroup{project: clean(r.identity.Project), code: r.err.Code, field: clean(r.err.Field)}
	if count := s.refusals.count(group, time.Now()); count != 0 {
		log.Printf("api: submission refused status=%d code=%s field=%+q project=%+q submission_key=%+q count=%d",
			r.err.Status, group.code, group.field, group.project, clean(r.identity.Key), count)
	}
}

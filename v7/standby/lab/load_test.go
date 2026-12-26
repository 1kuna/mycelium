//go:build linux || darwin

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// The load's own check: a queue that takes one submission twice, and starts both
// jobs, is found. One whose reply is only late isn't.
func TestTheLoadSeesADouble(t *testing.T) {
	for _, doubles := range []bool{true, false} {
		t.Run(fmt.Sprint(doubles), func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			jobs, byKey := map[string]*contract.Job{}, map[string]*contract.Job{}
			var waiting []contract.AttemptRef
			lost := false
			queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				var reply any = struct{}{}
				switch _, path, _ := strings.Cut(contract.RouteSubmit, " "); {
				case r.URL.Path == path:
					var s contract.Spec
					json.NewDecoder(r.Body).Decode(&s)
					j := byKey[s.SubmissionKey]
					first := j == nil
					if first || doubles && strings.HasSuffix(s.SubmissionKey, "-3") && !lost {
						j = &contract.Job{ID: fmt.Sprintf("job%d", len(jobs)), Spec: s, State: contract.StateSucceeded, Attempt: 1, Starts: 1}
						jobs[j.ID], byKey[s.SubmissionKey] = j, j
						waiting = append(waiting, contract.AttemptRef{Job: j.ID, Attempt: 1})
						lost = !first
					}
					if first && strings.HasSuffix(s.SubmissionKey, "-3") { // the reply is lost
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					reply = j
				case strings.HasSuffix(r.URL.Path, "/checkin"):
					out := contract.CheckinReply{}
					for _, ref := range waiting {
						out.Directives = append(out.Directives, contract.Directive{Ref: ref, Action: contract.ActStart})
					}
					waiting, reply = nil, out
				case strings.HasPrefix(r.URL.Path, "/api/jobs/"):
					reply = jobs[strings.TrimPrefix(r.URL.Path, "/api/jobs/")]
				}
				json.NewEncoder(w).Encode(reply)
			}))
			defer queue.Close()
			l := newLoad([]string{strings.TrimPrefix(queue.URL, "http://")})
			l.workers, l.every, l.submits, l.runs = 2, 10*time.Millisecond, 10*time.Millisecond, 1
			l.run()
			for start := time.Now(); ; time.Sleep(20 * time.Millisecond) {
				l.mu.Lock()
				done := len(l.accepted) > 10
				l.mu.Unlock()
				if done {
					break
				} else if time.Since(start) > 20*time.Second {
					t.Fatal("no work is done")
				}
			}
			l.check()
			l.check() // it is reported once
			close(l.stop)
			l.wg.Wait()
			if found := len(l.wrong) == 1 && strings.Contains(l.wrong[0], "was told of another"); found != doubles || !doubles && len(l.wrong) != 0 {
				t.Errorf("doubled %v, and it says %q", doubles, l.wrong)
			}
		})
	}
}

func TestTheLoadSeesTwoLeadersOfOneTerm(t *testing.T) {
	a, b := filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")
	lines := "12:00:00 LEADS term 7 of one as a/1\n12:00:09 LEADS term 9 of one as a/1\n12:00:10 LEADS te"
	if err := os.WriteFile(a, []byte(lines), 0o600); err != nil {
		t.Fatal(err)
	}
	for text, right := range map[string]bool{"12:00:01 LEADS term 8 of one as b/1\n1 LEADS term 9 of another as b/1\n": true, "12:00:09 LEADS term 9 of one as b/1\n": false} {
		if err := os.WriteFile(b, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if won, err := led([]string{a, b}); (err == nil) != right || right && won != 4 {
			t.Errorf("%q: %d terms, %v", text, won, err)
		}
	}
}

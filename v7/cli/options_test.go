package cli

import (
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/v7/contract"
)

func TestOptionHintsRespectArgumentBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name      string
		args      []string
		wantArgs  []string
		wantValue string
		wantHint  string
		wantError bool
	}{
		{
			name: "quoted booleans", args: []string{"--first --second"},
			wantError: true, wantHint: "Pass --first --second as separate arguments.",
		},
		{
			name: "unknown option in bundle", args: []string{"--first --absent"},
			wantError: true,
		},
		{
			name: "option needing a value in bundle", args: []string{"--first --value"},
			wantError: true,
		},
		{
			name: "value with spaces", args: []string{"--value", "--first --second"},
			wantValue: "--first --second",
		},
		{
			name: "inline value with spaces", args: []string{"--value=--first --second"},
			wantValue: "--first --second",
		},
		{
			name: "command arguments", args: []string{"--first", "--", "echo", "--first --second", "--file"},
			wantArgs: []string{"echo", "--first --second", "--file"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, parse := range []func(*flag.FlagSet, []string) error{parseOptions, parseMixed} {
				f := flag.NewFlagSet("run", flag.ContinueOnError)
				f.SetOutput(io.Discard)
				f.Bool("first", false, "")
				f.Bool("second", false, "")
				value := f.String("value", "", "")
				err := parse(f, tc.args)
				if tc.wantError {
					if err == nil || !strings.HasPrefix(err.Error(), "flag provided but not defined:") {
						t.Fatalf("parse error = %v", err)
					}
					if tc.wantHint == "" && strings.Contains(err.Error(), ". ") {
						t.Fatalf("unexpected hint: %v", err)
					}
					if tc.wantHint != "" && !strings.Contains(err.Error(), tc.wantHint) {
						t.Fatalf("missing hint: %v", err)
					}
					continue
				}
				if err != nil || *value != tc.wantValue || !slices.Equal(f.Args(), tc.wantArgs) {
					t.Fatalf("parse error = %v, value = %q, args = %q", err, *value, f.Args())
				}
			}
		})
	}
}

func TestResumeProjectCheck(t *testing.T) {
	var reads, resumes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/jobs/example":
			reads.Add(1)
			send(w, contract.Job{ID: "example", PauseRevision: 7, Spec: contract.Spec{Project: "one"}})
		case r.Method == http.MethodPost && r.URL.Path == "/api/jobs/example/resume":
			resumes.Add(1)
			var request contract.ResumeJobRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.IfRevision != 7 {
				t.Errorf("resume request = %+v, error = %v", request, err)
			}
			send(w, struct{}{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	for _, tc := range []struct {
		args  []string
		error string
		read  int32
		post  int32
	}{
		{args: []string{"example"}, read: 1, post: 1},
		{args: []string{"--project", "one", "example"}, read: 1, post: 1},
		{args: []string{"example", "--project", "two"}, error: `belongs to project "one"`, read: 1},
		{args: []string{"example", "--project="}, error: "--project requires the owning project name"},
	} {
		reads.Store(0)
		resumes.Store(0)
		args := append([]string{"resume"}, tc.args...)
		_, diagnostic, code := runCLI(t, server.URL, "", args...)
		if (code == 0) != (tc.error == "") || !strings.Contains(diagnostic, tc.error) ||
			reads.Load() != tc.read || resumes.Load() != tc.post {
			t.Errorf("%v: exit %d, diagnostic %q, reads %d, resumes %d", args, code, diagnostic, reads.Load(), resumes.Load())
		}
	}
}

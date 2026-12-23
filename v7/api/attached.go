package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"

	"mycelium/v7/contract"
)

// attachedHeader names the attached computer whose own credential sent a
// request. Only attachedMachine sets it.
const attachedHeader = "X-Myce-Attached"

func attachOpen(path string) bool {
	return path == "/api/attach/knock" || path == "/api/attach/pair"
}

// attachedMachine admits an attached computer's own credential to what its
// current jobs need and nothing else. It can't submit, list, read or cancel
// jobs, change policy, speak for another machine, publish an environment that
// others would run, hold or serve the queue's files, or lend itself to
// another job. It reads only the files its current jobs name.
func (s *server) attachedMachine(w http.ResponseWriter, r *http.Request) (ok, removed bool) {
	bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || s.o.Attached == nil || r.TLS == nil {
		return false, false
	}
	machine, removed := s.o.Attached(r.Context(), bearer)
	if machine == "" || removed {
		return false, removed
	}
	own, ok := attachedRoute(r.Method, r.URL.Path, machine)
	if !ok {
		return false, false
	}
	r.Header.Set(attachedHeader, machine)
	if !own {
		return true, false
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var claimed struct {
		Machine string `json:"machine"`
	}
	if err != nil || json.Unmarshal(data, &claimed) != nil || claimed.Machine != machine {
		return false, false
	}
	r.Body = io.NopCloser(bytes.NewReader(data))
	return true, false
}

// attachedRoute lists every route an attached computer may use. own: the
// body names the machine it speaks for, which must be itself.
func attachedRoute(method, path, machine string) (own, ok bool) {
	switch method + " " + path {
	case "GET /api/attach/self", "DELETE /api/attach/self", // its own facts, and giving up its own access
		"GET /api/ping", "GET /api/fleet/release", "GET /api/fleet/artifact",
		"POST /api/workers/" + machine + "/leave",
		contract.RouteDetails, // the reply names its machine, and details checks it
		"POST /api/files/preflight", "POST /api/files/input-claims":
		return false, true
	case contract.RouteCheckin, contract.RouteCheckinHint, contract.RouteEvidence, contract.RouteLaunch,
		contract.RouteComplete, contract.RouteCheckpoint, contract.RouteLogBatch, contract.RouteSleep,
		contract.RoutePipelinePull, contract.RoutePipelineSettle:
		return true, true
	}
	if strings.HasPrefix(path, "/api/files/uploads/") {
		return false, true
	}
	_, read := fileRead(path)
	return false, read && (method == http.MethodGet || method == http.MethodHead)
}

// fileRead is the digest a file read names.
func fileRead(path string) (sha string, ok bool) {
	for _, prefix := range []string{"/api/files/blobs/", "/api/files/checkpoint/resume/"} {
		if rest, found := strings.CutPrefix(path, prefix); found {
			return strings.TrimSuffix(rest, "/chunks"), true
		}
	}
	return "", false
}

// files passes a request to the file store. An attached computer is told
// that a file none of its current jobs names doesn't exist. A HEAD still
// answers, since an upload of a file the store already has relies on it.
func (s *server) files(w http.ResponseWriter, r *http.Request) {
	if machine := r.Header.Get(attachedHeader); machine != "" && r.Method == http.MethodGet {
		if sha, ok := fileRead(r.URL.Path); ok {
			named, err := s.given.names(r.Context(), s.q, machine, sha)
			if err != nil {
				fail(w, err)
				return
			}
			if !named {
				fail(w, &contract.APIError{Status: http.StatusNotFound, Code: "file_unknown", Message: "no job running here names this file"})
				return
			}
		}
	}
	s.blobs.ServeHTTP(w, r)
}

// given remembers which files each attached computer's current jobs name,
// so a job with many files isn't read once for each.
type given struct {
	mu sync.Mutex
	m  map[string]map[contract.AttemptRef]map[string]bool // machine, attempt, SHA-256
}

func (g *given) names(ctx context.Context, q contract.Queue, machine, sha string) (bool, error) {
	state, err := q.HostState(ctx, machine)
	if err != nil {
		return false, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for ref := range g.m[machine] {
		if !slices.Contains(state.Running, ref) {
			delete(g.m[machine], ref)
		}
	}
	for _, ref := range state.Running {
		if g.m[machine][ref] == nil {
			files, err := jobFiles(ctx, q, ref.Job)
			var api *contract.APIError
			if err != nil && !(errors.As(err, &api) && api.Status == http.StatusNotFound) { // a job already forgotten names nothing
				return false, err
			}
			g.addLocked(machine, ref, files)
		}
		if g.m[machine][ref][sha] {
			return true, nil
		}
	}
	return false, nil
}

func (g *given) addLocked(machine string, ref contract.AttemptRef, files []contract.FileRef) {
	if g.m == nil {
		g.m = map[string]map[contract.AttemptRef]map[string]bool{}
	}
	if g.m[machine] == nil {
		g.m[machine] = map[contract.AttemptRef]map[string]bool{}
	}
	if g.m[machine][ref] == nil {
		g.m[machine][ref] = map[string]bool{}
	}
	for _, f := range files {
		g.m[machine][ref][f.SHA256] = true
	}
}

// lease adds the files of pipeline tasks a running job was just handed.
func (g *given) lease(ctx context.Context, q contract.Queue, machine string, replica contract.AttemptRef, tasks []contract.PipelineLease) error {
	if len(tasks) == 0 {
		return nil
	}
	if _, err := g.names(ctx, q, machine, ""); err != nil { // the job's own files first
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, t := range tasks {
		g.addLocked(machine, replica, manifest(t.Inputs))
	}
	return nil
}

func manifest(m contract.FileManifest) (out []contract.FileRef) {
	for _, f := range m {
		out = append(out, f)
	}
	return out
}

// jobFiles is every stored file one job's launch can name.
func jobFiles(ctx context.Context, q contract.Queue, id string) ([]contract.FileRef, error) {
	j, err := q.Job(ctx, id)
	if err != nil {
		return nil, err
	}
	out := manifest(j.Spec.Files)
	recipe := func(assets contract.FileManifest, ref *contract.FileRef) {
		out = append(out, manifest(assets)...)
		if ref != nil {
			out = append(out, *ref)
		}
	}
	if j.Dependency != nil {
		recipe(j.Dependency.Files, nil)
	}
	if j.ResumeFiles != nil {
		recipe(j.ResumeFiles.Files, nil)
	}
	for _, in := range j.Spec.SharedInputs {
		recipe(in.Manifest, &contract.FileRef{SHA256: in.SHA256})
	}
	if j.Extension != nil {
		e, err := q.Extension(ctx, j.Extension.Digest)
		if err != nil {
			return nil, err
		}
		recipe(e.Assets, e.FilesRef)
		for _, v := range e.Variants {
			for _, r := range v.Environments {
				recipe(r.Assets, r.FilesRef)
			}
		}
	}
	return out, nil
}

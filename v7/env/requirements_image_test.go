//go:build linux || darwin

package env

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// Stand in for the registry resolution only. Real uv installs the broker's
// wheel plan and checks the submitted pins against the selected artifacts.
type registryRunner struct {
	execRunner
	plan        []byte
	resolutions int
}

func (*registryRunner) ProtectsPublicImages() bool { return true }

func (r *registryRunner) Start(ctx context.Context, spec contract.ProcessSpec) (contract.Process, error) {
	if !slices.Contains(spec.Command, "compile") {
		return r.execRunner.Start(ctx, spec)
	}
	r.resolutions++
	if r.plan == nil {
		return nil, errors.New("registry unavailable")
	}
	if err := os.WriteFile(filepath.Join(spec.Workdir, wheelPlanFile), r.plan, 0600); err != nil {
		return nil, err
	}
	p := &scriptedProc{done: make(chan contract.Exit, 1)}
	p.end(0)
	return p, nil
}

func TestEphemeralRegistryPinsReuseVerifiedWheels(t *testing.T) {
	need(t, "uv")
	need(t, "python3")
	root := t.TempDir()
	python := run(t, root, "python3", "-c", "import sys; print('.'.join(map(str, sys.version_info[:3])))")
	payload := fixtureWheel(t, "fixture_pkg")
	digest := fmt.Sprintf("%x", sha256.Sum256(payload))
	const source = "https://files.pythonhosted.org/packages/fixture_pkg-1.0-py3-none-any.whl"
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != source {
			return nil, fmt.Errorf("unexpected artifact URL %s", r.URL)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(payload)), ContentLength: int64(len(payload))}, nil
	})
	runner := &registryRunner{}
	sweep := &sweeper{}
	var firstKey string
	var starts int
	want := "1.0"
	for i, project := range []string{"first", "repeat", "repacked"} {
		if project == "repacked" {
			// The project, file URL and package version do not identify the
			// wheel bytes. The registry replaced the archive in place.
			payload = fixtureWheelWithMain(t, "fixture_pkg", "print('repacked')")
			digest = fmt.Sprintf("%x", sha256.Sum256(payload))
			want = "repacked"
		}
		runner.plan = fmt.Appendf(nil, `lock-version = "1.0"
created-by = "uv"
[[packages]]
name = "fixture-pkg"
version = "1.0"
wheels = [{url = %q, hashes = {sha256 = %q}}]
`, source, digest)
		spec := contract.Spec{Project: project, WorkerData: contract.WorkerDataEphemeral,
			Environment: contract.Environment{LockFile: "requirements.txt", Python: python,
				Files: map[string][]byte{"requirements.txt": []byte("Fixture.Pkg==1.0  # exact pin\n")}}}
		vs, err := Variants(spec, nil)
		if err != nil {
			t.Fatal(err)
		}
		recipe := *vs[0].Environment
		if recipe.PublicPackages || recipe.ImageKey != "" {
			t.Fatal("unhashed requirements must never go to a retained direct installer")
		}
		cache := New(root, sweep, runner).(*Cache)
		cache.public.cloneTree = testCopyView(t)
		attempt := t.TempDir()
		var retained string
		req := contract.EnvRequest{Recipe: recipe, PrivateRoot: filepath.Join(attempt, "private"), ViewRoot: filepath.Join(attempt, "view"),
			RecordPublicEnvironment: func(key string) error { retained = key; return nil }}
		req.CacheOnly = true
		if _, err := cache.Prepare(t.Context(), req); !errors.Is(err, contract.ErrPublicViewUnavailable) ||
			retained != "" || len(runner.started()) != starts || runner.resolutions != i {
			t.Fatalf("cache-only grant bypassed freshness or started work: %q, %v", retained, err)
		}
		req.CacheOnly = false
		before := time.Now()
		act, err := cache.Prepare(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		if act.View == nil || act.Dir != req.ViewRoot || retained != act.Key || exists(req.PrivateRoot) {
			t.Fatalf("expected a journaled attempt-owned view, got %+v, receipt %q", act, retained)
		}
		if got := run(t, attempt, filepath.Join(act.Dir, "venv", "bin", "fixture_pkg")); got != want {
			t.Fatalf("installed entry point returned %q, want %q", got, want)
		}
		t.Logf("%s environment and entry point in %s via %s", project, time.Since(before), act.View.Method)
		if exists(filepath.Join(act.Dir, "attempt-data")) {
			t.Fatal("a previous attempt's write reached the new view")
		}
		mustWrite(t, filepath.Join(act.Dir, "attempt-data"), []byte(project), 0600)
		if exists(filepath.Join(cache.public.envDir(act.Key), "attempt-data")) {
			t.Fatal("attempt data reached the reusable image")
		}
		act.CloseViews()
		cache.Release(act.Key)
		if runner.resolutions != i+1 {
			t.Fatalf("expected one resolution per attempt, got %d after %d attempts", runner.resolutions, i+1)
		}
		switch project {
		case "first":
			firstKey, starts = act.Key, len(runner.started())
		case "repeat":
			if act.Key != firstKey || len(runner.started()) != starts || len(sweep.needs) != 1 {
				t.Fatalf("reopened cache started another build: %q, %d steps, admissions %v", act.Key, len(runner.started())-starts, sweep.needs)
			}
		case "repacked":
			if act.Key == firstKey || len(sweep.needs) != 2 || !exists(cache.public.envDir(firstKey)) {
				t.Fatalf("repacked wheel needs a separate image: %q, admissions %v", act.Key, sweep.needs)
			}
		}
		m, err := readMarker(cache.public.envDir(act.Key))
		if err != nil || !slices.Equal(m.WheelDigests, []string{digest}) {
			t.Fatalf("verified wheel identities %v, %v", m.WheelDigests, err)
		}
		_, artifacts, err := PublicRetention(root, retained)
		if err != nil || !slices.Equal(artifacts, []string{"environment:sha256:" + act.Key, "wheel:sha256:" + digest}) {
			t.Fatalf("retention evidence %v, %v", artifacts, err)
		}
		if project == "repacked" {
			plan := runner.plan
			runner.plan = nil
			req.ViewRoot = filepath.Join(attempt, "offline")
			retained = ""
			if _, err := cache.Prepare(t.Context(), req); !errors.Is(err, contract.ErrPublicEnvironmentBuild) || retained != "" || exists(req.ViewRoot) {
				t.Fatalf("failed refresh must not activate an existing image: %v, %q", err, retained)
			}
			runner.plan = plan
		}
	}
	// The resolver's digest cannot replace a hash that the author supplied.
	bad := pythonRequirements("fixture-pkg==1.0 --hash=sha256:" + strings.Repeat("0", 64) + "\n")
	bad.Python = python
	bad.Key = publicRecipeKey(bad)
	cache := New(root, sweep, runner).(*Cache)
	_, err := cache.public.preparePublic(t.Context(), contract.EnvRequest{Recipe: bad})
	if err == nil || !strings.Contains(err.Error(), "uv rejected the submitted requirement pins") || exists(cache.public.envDir(bad.Key)) {
		t.Fatalf("published despite a mismatched authored pin: %v", err)
	}
}

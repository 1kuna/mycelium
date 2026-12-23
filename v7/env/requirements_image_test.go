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

	"mycelium/v7/contract"
)

type protectedRunner struct{ execRunner }

func (*protectedRunner) ProtectsPublicImages() bool { return true }

// Stand in for the registry resolution only. Real uv installs the broker's
// wheel plan and checks the submitted pins against the selected artifacts.
type registryRunner struct {
	protectedRunner
	plan        []byte
	resolutions int
}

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
	p.end(contract.Exit{})
	return p, nil
}

// The resolver's digest cannot replace a hash that the author supplied.
func TestMismatchedAuthoredHashIsRefused(t *testing.T) {
	need(t, "uv")
	need(t, "python3")
	root := t.TempDir()
	payload := fixtureWheel(t, "fixture_pkg")
	const source = "https://files.pythonhosted.org/packages/fixture_pkg-1.0-py3-none-any.whl"
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != source {
			return nil, fmt.Errorf("unexpected artifact URL %s", r.URL)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(payload)), ContentLength: int64(len(payload))}, nil
	})
	bad := pythonRequirements("fixture-pkg==1.0 --hash=sha256:" + strings.Repeat("0", 64) + "\n")
	bad.Python = run(t, root, "python3", "-c", "import sys; print('.'.join(map(str, sys.version_info[:3])))")
	bad.Key = publicRecipeKey(bad)
	runner := &registryRunner{plan: fmt.Appendf(nil, `lock-version = "1.0"
created-by = "uv"
[[packages]]
name = "fixture-pkg"
version = "1.0"
wheels = [{url = %q, hashes = {sha256 = "%x"}}]
`, source, sha256.Sum256(payload))}
	cache := New(root, &sweeper{}, runner).(*Cache)
	_, err := cache.public.preparePublic(t.Context(), contract.EnvRequest{Recipe: bad})
	if err == nil || !strings.Contains(err.Error(), "uv rejected the submitted requirement pins") || exists(cache.public.envDir(bad.Key)) {
		t.Fatalf("published despite a mismatched authored pin: %v", err)
	}
}

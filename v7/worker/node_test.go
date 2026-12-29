package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestNodeLayoutUsesWritableStagedMembers(t *testing.T) {
	root := t.TempDir()
	cache, work := filepath.Join(root, "cache"), filepath.Join(root, "work")
	const member = "apps/test"
	for _, dir := range []string{
		filepath.Join(cache, "node_modules"),
		filepath.Join(cache, member, "node_modules"),
		filepath.Join(work, member),
	} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(work, member, "index.js"), []byte("edited"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..", member), filepath.Join(cache, "node_modules", "test")); err != nil {
		t.Fatal(err)
	}
	r := contract.EnvironmentRecipe{Backend: "pnpm", LockFile: "pnpm-lock.yaml", Files: map[string][]byte{
		member + "/package.json": []byte(`{"name":"test"}`),
	}}
	act := contract.Activation{Dir: cache, Env: map[string]string{"PATH": filepath.Join(cache, "node_modules", ".bin")}}
	if err := placeNodeModules(t.Context(), contract.AttemptDirs{Root: root, Work: work}, r, &act); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(work, "node_modules", "test", "index.js"))
	if err != nil || string(data) != "edited" {
		t.Fatalf("workspace source = %q, %v", data, err)
	}
	if err := os.WriteFile(filepath.Join(work, member, "node_modules", ".vite-temp"), []byte("fixture"), 0644); err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(work, "node_modules", ".bin"); act.Env["PATH"] != want {
		t.Fatalf("activated PATH = %q, want %q", act.Env["PATH"], want)
	}
}

type optionalNodeFailure struct {
	fakeEnvs
	err error
}

func (e optionalNodeFailure) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	if req.Recipe.Backend != "pnpm" {
		return e.fakeEnvs.Prepare(ctx, req)
	}
	if e.err != nil {
		return contract.Activation{}, e.err
	}
	<-ctx.Done()
	return contract.Activation{}, ctx.Err()
}

func TestOptionalNodeFailureRunsOriginalCommand(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		reason string
	}{
		{"installer", errors.New("npm is unavailable"), "npm is unavailable"},
		{"disk", syscall.ENOSPC, syscall.ENOSPC.Error()},
		{"memory", syscall.ENOMEM, syscall.ENOMEM.Error()},
		{"timeout", nil, "deadline exceeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.w.cfg.Envs = optionalNodeFailure{err: tc.err}
			entry := start(ref1, func(l *contract.Launch) {
				l.OptionalNode = &contract.Environment{Backend: "pnpm", LockFile: "pnpm-lock.yaml", Files: map[string][]byte{
					"pnpm-lock.yaml": []byte("lockfileVersion: '9.0'\n"),
					"package.json":   []byte(`{"name":"fixture"}`),
				}}
				l.Command = []string{"node", "--version"}
				start := h.clock.Now().Add(10*time.Second + time.Millisecond)
				l.StartBy = &start
			})
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{entry}})
			h.cycle()
			h.until(func() bool { return h.runner.count() == 1 || h.phase(ref1, contract.PhaseRefused)() }, false)
			if h.runner.count() != 1 {
				t.Fatal("the original command did not start in the same attempt")
			}
			h.cycle()
			report, _ := h.report(ref1)
			if report.EnvironmentView == nil || !strings.Contains(report.EnvironmentView.NodePreparation, tc.reason) {
				t.Fatalf("expected preparation note %q, got %+v", tc.reason, report.EnvironmentView)
			}
		})
	}
}

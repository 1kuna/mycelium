package worker

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"testing"

	"mycelium/v7/contract"
)

const npmWorkspaceManifest = `{"name":"@fixture/app","main":"index.js"}`

type stagedNPMWorkspace struct{ fakeStager }

func (stagedNPMWorkspace) Stage(_ context.Context, _ contract.Launch, work string) (contract.Staged, error) {
	member := filepath.Join(work, "project/apps/app")
	if err := os.MkdirAll(member, 0o755); err != nil {
		return contract.Staged{}, err
	}
	if err := os.WriteFile(filepath.Join(member, "package.json"), []byte(npmWorkspaceManifest), 0o644); err != nil {
		return contract.Staged{}, err
	}
	return contract.Staged{}, os.WriteFile(filepath.Join(member, "index.js"), []byte("module.exports = require('value')"), 0o644)
}

func TestNPMWorkspaceUsesStagedMembers(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("Node is needed for the module-resolution fixture")
	}
	cache := t.TempDir()
	write := func(name, data string) {
		t.Helper()
		file := filepath.Join(cache, name)
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("node_modules/peer/index.js", "module.exports = require('@fixture/app')")
	write("node_modules/value/index.js", "module.exports = 0")
	write("apps/app/node_modules/value/index.js", "module.exports = 42")
	write("apps/app/package.json", npmWorkspaceManifest)
	write("apps/app/index.js", "module.exports = -1")
	if err := os.Mkdir(filepath.Join(cache, "node_modules/@fixture"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../../apps/app", filepath.Join(cache, "node_modules/@fixture/app")); err != nil {
		t.Fatal(err)
	}

	for _, class := range []string{"test", "production", "deadline"} {
		t.Run(class, func(t *testing.T) {
			h := newHarness(t)
			h.w.cfg.Stager, h.w.cfg.Envs = stagedNPMWorkspace{}, npmEnvs{dir: cache}
			entry := start(ref1, func(l *contract.Launch) {
				l.Class = class
				l.Variant.Environment = &contract.EnvironmentRecipe{Backend: "npm", LockFile: "project/package-lock.json", Files: map[string][]byte{
					"package.json":          []byte(`{"workspaces":["apps/*"]}`),
					"package-lock.json":     []byte(`{"lockfileVersion":3,"packages":{"":{},"node_modules/@fixture/app":{"resolved":"apps/app","link":true},"apps/app":{}}}`),
					"apps/app/package.json": []byte(npmWorkspaceManifest),
				}}
				l.Workdir = "project/apps/app"
				l.Command = []string{node, "-e", `
					const assert = require('node:assert/strict');
					const fs = require('node:fs');
					assert.equal(require('peer'), 42);
					assert.equal(require.resolve('@fixture/app'), fs.realpathSync('./index.js'));
				`}
			})
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{entry}})
			h.cycle()
			h.until(func() bool { return h.runner.count() == 1 || h.phase(ref1, contract.PhaseRefused)() }, false)
			if h.runner.count() == 0 {
				t.Fatal("worker refused a staged npm workspace")
			}
			spec := h.runner.spec(0)
			cmd := exec.CommandContext(t.Context(), spec.Command[0], spec.Command[1:]...)
			cmd.Dir, cmd.Env = spec.Workdir, []string{}
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("Node could not resolve the staged workspace and nested dependency: %v\n%s", err, out)
			}
			projectModules, err := os.Readlink(filepath.Join(spec.Dirs.Work, "project/node_modules"))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(spec.ReadOnly, cache) || !slices.Contains(spec.ReadOnly, filepath.Dir(projectModules)) {
				t.Fatal("worker did not protect both the workspace view and cache")
			}
			wantOverlay := ""
			if runtime.GOOS == "linux" && class == "test" {
				wantOverlay = projectModules
			}
			if spec.NPMModules != wantOverlay {
				t.Fatalf("writable package view = %q, want %q", spec.NPMModules, wantOverlay)
			}
		})
	}
}

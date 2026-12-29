package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"testing"

	"mycelium/v7/contract"
)

const npmWorkspaceManifest = `{"name":"@fixture/app","main":"index.js","bin":"cli.js"}`

type stagedNPMWorkspace struct{ fakeStager }

func (stagedNPMWorkspace) Stage(_ context.Context, _ contract.Launch, work string) (contract.Staged, error) {
	lib := filepath.Join(work, "project/apps/lib")
	if err := os.MkdirAll(lib, 0o755); err != nil {
		return contract.Staged{}, err
	}
	if err := os.WriteFile(filepath.Join(lib, "package.json"), []byte(`{"name":"@fixture/lib"}`), 0o644); err != nil {
		return contract.Staged{}, err
	}
	if err := os.WriteFile(filepath.Join(lib, "index.js"), []byte("module.exports = 1"), 0o644); err != nil {
		return contract.Staged{}, err
	}
	member := filepath.Join(work, "project/apps/app")
	if err := os.MkdirAll(member, 0o755); err != nil {
		return contract.Staged{}, err
	}
	if err := os.WriteFile(filepath.Join(member, "package.json"), []byte(npmWorkspaceManifest), 0o644); err != nil {
		return contract.Staged{}, err
	}
	if err := os.WriteFile(filepath.Join(member, "cli.js"), []byte("#!/usr/bin/env node\nconsole.log(require('./index.js'))\n"), 0o644); err != nil {
		return contract.Staged{}, err
	}
	return contract.Staged{}, os.WriteFile(filepath.Join(member, "index.js"), []byte("module.exports = require('value') + require('@fixture/lib')"), 0o644)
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

	if err := os.Symlink("../../apps/lib", filepath.Join(cache, "node_modules/@fixture/lib")); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		class string
		copy  bool
	}{
		{"test", true}, {"production", true}, {"deadline", true}, {"test", false},
	} {
		class, copyModules := test.class, test.copy
		lock := `{"lockfileVersion":3,"packages":{"":{},"node_modules/@fixture/app":{"resolved":"apps/app","link":true},"apps/app":{},"node_modules/@fixture/lib":{"resolved":"apps/lib","link":true},"apps/lib":{},"node_modules/value":{},"apps/app/node_modules/value":{}`
		name := class + "/links"
		if copyModules {
			lock += `,"node_modules/peer":{"peerDependencies":{"@fixture/app":"*"}}`
			name = class + "/copy"
		}
		lock += "}}"
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.w.cfg.Stager, h.w.cfg.Envs = stagedNPMWorkspace{}, npmEnvs{dir: cache}
			entry := start(ref1, func(l *contract.Launch) {
				l.Class = class
				l.Variant.Environment = &contract.EnvironmentRecipe{Backend: "npm", LockFile: "project/package-lock.json", Files: map[string][]byte{
					"package.json":          []byte(`{"workspaces":["apps/*"]}`),
					"package-lock.json":     []byte(lock),
					"apps/app/package.json": []byte(npmWorkspaceManifest),
					"apps/lib/package.json": []byte(`{"name":"@fixture/lib"}`),
				}}
				l.Workdir = "project/apps/app"
				l.Command = []string{node, "-e", `
					const assert = require('node:assert/strict');
					const fs = require('node:fs');
					assert.equal(require('@fixture/app'), 43);
					assert.equal(require.resolve('@fixture/app'), fs.realpathSync('./index.js'));
				`}
				if copyModules {
					l.Command[2] += "assert.equal(require('peer'), 43);"
				}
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
			value, err := os.Lstat(filepath.Join(projectModules, "value"))
			if err != nil {
				t.Fatal(err)
			}
			if (value.Mode()&os.ModeSymlink == 0) != copyModules {
				t.Fatalf("unexpected layout for registry package: %v", value.Mode())
			}
			bin := filepath.Join(projectModules, ".bin", "app")
			out, err := exec.CommandContext(t.Context(), node, bin).CombinedOutput()
			if err != nil || string(out) != "43\n" {
				t.Fatalf("workspace bin: %v\n%s", err, out)
			}
			if runtime.GOOS != "windows" {
				if info, err := os.Stat(bin); err != nil || info.Mode().Perm()&0o111 != 0o111 {
					t.Fatalf("workspace bin is not executable: %v", err)
				}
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

func TestPNPMWorkspaceReusesRegistryPackages(t *testing.T) {
	cache, root := t.TempDir(), t.TempDir()
	alias := filepath.Join(root, "cache-alias")
	if err := os.Symlink(cache, alias); err != nil {
		t.Fatal(err)
	}
	work := filepath.Join(root, "work")
	for _, dir := range []string{
		filepath.Join(cache, "node_modules", ".pnpm", "dep@1", "node_modules", "dep"),
		filepath.Join(cache, "node_modules", ".pnpm", "node_modules"),
		filepath.Join(cache, "packages", "value"),
		filepath.Join(work, "packages", "value"),
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	const manifest = `{"name":"value"}`
	for _, dir := range []string{cache, work} {
		if err := os.WriteFile(filepath.Join(dir, "packages", "value", "package.json"), []byte(manifest), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	modules := filepath.Join(cache, "node_modules")
	if err := os.Symlink(filepath.Join("..", "packages", "value"), filepath.Join(modules, "value")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..", "..", "..", "packages", "value"),
		filepath.Join(modules, ".pnpm", "node_modules", "value")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(".pnpm", "dep@1", "node_modules", "dep"), filepath.Join(modules, "dep")); err != nil {
		t.Fatal(err)
	}
	recipe := &contract.EnvironmentRecipe{Backend: "pnpm", LockFile: "pnpm-lock.yaml", Files: map[string][]byte{
		"packages/value/package.json": []byte(manifest),
	}}
	view, err := npmWorkspaceView(t.Context(), fakeSweeper{}, contract.AttemptDirs{Root: root, Work: work}, recipe, alias)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(filepath.Join(view, "node_modules", ".pnpm"))
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("virtual store was copied instead of linked: %v, %v", info, err)
	}
	link := filepath.Join(view, "node_modules", "value")
	if dest, err := os.Readlink(link); err != nil || dest != filepath.Join(work, "packages", "value") {
		t.Fatalf("direct workspace resolves to %q: %v", dest, err)
	}

	// pnpm may resolve a peer via a second link inside its virtual store.
	internal := filepath.Join(modules, ".pnpm", "dep@1", "node_modules", "value")
	if err := os.Symlink(filepath.Join("..", "..", "..", "value"), internal); err != nil {
		t.Fatal(err)
	}
	view, err = npmWorkspaceView(t.Context(), fakeSweeper{}, contract.AttemptDirs{Root: root, Work: work}, recipe, alias)
	if err != nil {
		t.Fatal(err)
	}
	link = filepath.Join(view, "node_modules", ".pnpm", "dep@1", "node_modules", "value")
	if dest, err := os.Readlink(link); err != nil || dest != filepath.Join(work, "packages", "value") {
		t.Fatalf("virtual store workspace link resolves to %q: %v", dest, err)
	}

	if err := os.Remove(internal); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(internal), "dep", "package.json"),
		[]byte(`{"name":"dep","peerDependencies":{"value":"*"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	view, err = npmWorkspaceView(t.Context(), fakeSweeper{}, contract.AttemptDirs{Root: root, Work: work}, recipe, alias)
	if err != nil {
		t.Fatal(err)
	}
	link = filepath.Join(view, "node_modules", ".pnpm", "node_modules", "value")
	if dest, err := os.Readlink(link); err != nil || dest != filepath.Join(work, "packages", "value") {
		t.Fatalf("hoisted workspace peer resolves to %q: %v", dest, err)
	}
}

func TestNodeMemberHasWritablePackageView(t *testing.T) {
	root, cache := t.TempDir(), t.TempDir()
	work := filepath.Join(root, "work")
	const member = "apps/test"
	for _, dir := range []string{
		filepath.Join(cache, "node_modules"),
		filepath.Join(cache, member, "node_modules", "dep"),
		filepath.Join(work, member),
	} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(work, member, "package.json"), []byte(`{"name":"test"}`), 0644); err != nil {
		t.Fatal(err)
	}
	r := &contract.EnvironmentRecipe{Backend: "pnpm", LockFile: "pnpm-lock.yaml", Files: map[string][]byte{
		"package.json": []byte(`{"private":true}`), member + "/package.json": []byte(`{"name":"test"}`),
	}}
	if _, err := npmWorkspaceView(t.Context(), nil, contract.AttemptDirs{Root: root, Work: work}, r, cache); err != nil {
		t.Fatal(err)
	}
	modules := filepath.Join(work, member, "node_modules")
	info, err := os.Lstat(modules)
	if err != nil || !info.IsDir() {
		t.Fatalf("expected a private member directory: %v, %v", info, err)
	}
	if err := os.WriteFile(filepath.Join(modules, ".vite-temp"), []byte("fixture"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cache, member, "node_modules", ".vite-temp")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("attempt wrote to the cache: %v", err)
	}
}

type unavailablePNPM struct {
	fakeEnvs
	err error
}

func (e unavailablePNPM) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	if req.Recipe.Backend == "pnpm" {
		return contract.Activation{}, e.err
	}
	return e.fakeEnvs.Prepare(ctx, req)
}

func TestOptionalNodeLockFailureRunsCommand(t *testing.T) {
	ce := func(op, class, code, detail string) error {
		return &contract.CauseError{Cause: contract.Cause{Operation: op, Class: class, Code: code, DetailCode: detail, Reason: "fixture"}}
	}
	for _, failure := range []struct {
		name string
		err  error
	}{
		{"job_unsolvable", ce("environment", "job", contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticUnsolvable)},
		{"host_network", ce("environment", "host", contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticNetwork)},
		{"host_installer", ce("environment", "host", contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticInstaller)},
		{"host_setup", ce("environment", "host", contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticSetup)},
		{"host_sandbox", ce("environment", "host", contract.CauseIsolatedBuildUnavailable, contract.BuildDiagnosticSandbox)},
		{"host_disk_limit", ce("environment", "host", contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticDiskLimit)},
		{"host_lock_timeout", ce("environment", "host", contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticLockTimeout)},
		{"cache_not_ready", ce("environment", "host", contract.CauseEnvironmentNotReady, "")},
		{"launch_busy", ce("launch", "host", contract.CauseLaunchBusy, "")},
		{"process_capacity", ce("launch", "host", contract.CauseProcessCapacity, "")},
		{"descriptor_capacity", ce("launch", "host", contract.CauseDescriptorCapacity, "")},
		{"supervisor_busy", ce("launch", "host", contract.CauseSupervisorExecutableBusy, "")},
		{"ram_probe", ce("launch", "host", contract.CauseRAMProbeUnavailable, "")},
		{"memory_headroom", ce("environment", "host", contract.CauseMemoryHeadroom, "")},
		{"wrapped_ENOMEM", fmt.Errorf("install: %w", syscall.ENOMEM)},
		{"wrapped_ENOSPC", fmt.Errorf("install: %w", syscall.ENOSPC)},
		{"network_wrapping_ENOMEM", &contract.CauseError{Cause: contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticInstaller}, Err: syscall.ENOMEM}},
		{"plain_error", errors.New("fixture")},
		{"contact_lost", ce("environment", "host", contract.CauseContactLost, "")},
	} {
		for _, optional := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/optional=%v", failure.name, optional), func(t *testing.T) {
				h := newHarness(t)
				h.w.cfg.Envs = unavailablePNPM{err: failure.err}
				entry := start(ref1, func(l *contract.Launch) {
					l.Variant.Environment = &contract.EnvironmentRecipe{
						Backend: "pnpm", LockFile: "pnpm-lock.yaml", OptionalNode: optional,
					}
					l.Command = []string{"node", "--version"}
				})
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{entry}})
				h.cycle()
				h.until(func() bool { return h.runner.count() == 1 || h.phase(ref1, contract.PhaseRefused)() }, false)
				want := failure.name == "job_unsolvable" && optional
				if ran := h.runner.count() == 1; ran != want {
					t.Fatalf("ran the command: %v, want %v", ran, want)
				}
			})
		}
	}
}

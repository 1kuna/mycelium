package env

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestBuildVolumeAllowsGitPackCreation(t *testing.T) {
	if reason := buildVolumeDependencyProblem(); reason != "" {
		t.Skip(reason)
	}
	stage := t.TempDir()
	t.Cleanup(func() {
		if err := removeBuildStage(stage); err != nil {
			t.Error(err)
		}
	})
	work, err := mountBuildVolume(t.Context(), stage, 96<<20, nil)
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(work, "tmp_pack")
	f, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0444)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.WriteString("pack")
	if err := errors.Join(writeErr, f.Close()); err != nil {
		t.Fatal(err)
	}
	if f, err := os.OpenFile(name, os.O_WRONLY, 0); !errors.Is(err, fs.ErrPermission) {
		if err == nil {
			f.Close()
		}
		t.Fatalf("a new write open must respect the file mode: %v", err)
	}
}

type isolatedProbeRunner struct{ contract.Runner }

func (isolatedProbeRunner) IsolatesBuilds() bool { return true }

func TestIsolatedBuildStatusNamesMissingFuse2fs(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	c := &Cache{project: &Cache{}, run: isolatedProbeRunner{}}
	if reason := c.IsolatedBuildStatus(t.Context()); !strings.Contains(reason, "fuse2fs") {
		t.Fatalf("wanted the missing staging dependency in inventory, got %q", reason)
	}
}

func TestPrepareWithdrawsIsolationWhenFuse2fsDisappears(t *testing.T) {
	bin := t.TempDir()
	fuse := filepath.Join(bin, "fuse2fs")
	if err := os.WriteFile(fuse, []byte("#!/bin/sh\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	c := NewWithProjectWheels(t.TempDir(), nil, isolatedProbeRunner{}, nil).(*Cache)
	if !c.hasIsolatedBuildRuntime() {
		t.Fatal("fixture must have a build runtime")
	}
	if err := os.Remove(fuse); err != nil {
		t.Fatal(err)
	}
	r := sourceLockFixture(t, "registry")
	r.ImageKey = isolatedImageKey(r, "fixture")
	r.Key = r.ImageKey
	_, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r})
	var failure *contract.CauseError
	if !errors.As(err, &failure) || failure.Cause.Code != contract.CauseIsolatedBuildUnavailable ||
		failure.Cause.DetailCode != contract.BuildDiagnosticStaging ||
		!strings.Contains(failure.Cause.Reason, "fuse2fs") {
		t.Fatalf("expected capability withdrawal with the missing prerequisite, got %v", err)
	}
}

func TestPrepareWithdrawsIsolationWithoutFuseAccess(t *testing.T) {
	if dev, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0); err == nil {
		dev.Close()
		t.Skip("requires a test host without access to /dev/fuse")
	}
	bin := t.TempDir()
	for _, tool := range []string{"fuse2fs", "fusermount3", "mke2fs"} {
		if err := os.WriteFile(filepath.Join(bin, tool), []byte("#!/bin/sh\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin)
	c := NewWithProjectWheels(t.TempDir(), nil, isolatedProbeRunner{}, nil).(*Cache)
	r := sourceLockFixture(t, "registry")
	r.ImageKey = isolatedImageKey(r, "fixture")
	r.Key = r.ImageKey
	_, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r})
	var failure *contract.CauseError
	if !errors.As(err, &failure) || failure.Cause.Code != contract.CauseIsolatedBuildUnavailable ||
		failure.Cause.DetailCode != contract.BuildDiagnosticStaging ||
		failure.Cause.Reason != "bounded staging requires read and write access to /dev/fuse" {
		t.Fatalf("expected capability withdrawal with the device prerequisite, got %v", err)
	}
}

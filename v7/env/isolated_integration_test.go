//go:build darwin || linux

package env

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/runtime"
)

func TestMain(m *testing.M) {
	runtime.RunChild()
	os.Exit(m.Run())
}

func TestCapableWorkerSharesPublicImageAcrossProjects(t *testing.T) {
	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	bin := t.TempDir()
	// Synthetic installer. Run it through the native sandbox and real
	// staging volume, publication and copy-on-write activation.
	script := `#!/bin/sh
set -eu
case "$2" in
venv)
	mkdir -p "$UV_PROJECT_ENVIRONMENT/bin" "$UV_PROJECT_ENVIRONMENT/lib/python3.12/site-packages"
	printf 'home = %s\n' "$UV_PYTHON_INSTALL_DIR" > "$UV_PROJECT_ENVIRONMENT/pyvenv.cfg"
	printf '#!/bin/sh\nexit 0\n' > "$UV_PROJECT_ENVIRONMENT/bin/python"
	chmod 700 "$UV_PROJECT_ENVIRONMENT/bin/python"
	;;
pip)
	case " $* " in *" --only-binary :all: "*) ;; *) exit 12 ;; esac
	printf 'public package\n' > "$UV_PROJECT_ENVIRONMENT/payload"
	;;
*) exit 13 ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "uv"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	root := t.TempDir()
	run := runtime.New(runtime.Config{BuildDataRoot: root, PublicImages: PublicImageRoot(root), PrivateWheelCache: ProjectWheelCache(root)})
	sweep := files.NewSweeper()
	c := NewWithProjectWheels(root, sweep, run, nil).(*Cache)
	c.public.stagingBytes = 96 << 20
	if reason := c.IsolatedBuildStatus(t.Context()); reason != "" {
		t.Skip(reason)
	}
	if err := c.ProbeWheelViews(t.Context(), filepath.Join(root, "attempts", "probe"), func() {}); err != nil {
		t.Skip("worker cannot create a protected copy-on-write view on this storage")
	}

	inv := contract.Inventory{IsolatedEnvironmentBuilds: "ready", WheelImages: true}
	var shared string
	var ordinary string
	for i, project := range []string{"project-a", "project-b"} {
		recipe := pythonRequirements("example==1 --hash=sha256:" + digest + "\n")
		spec := contract.Spec{Project: project, WorkerData: contract.WorkerDataEphemeral,
			Environment: contract.Environment{LockFile: recipe.LockFile, Python: recipe.Python, Files: recipe.Files}}
		variants, err := Variants(spec, nil)
		if err != nil {
			t.Fatal(err)
		}
		selected := variants[0].ForInventory(inv).Environment
		if !selected.IsolatedImage() {
			t.Fatal("capable worker did not select an isolated image")
		}
		if i == 0 {
			ordinary = RecipeKey(recipe)
			act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: *selected})
			if err != nil {
				t.Fatal(err)
			}
			c.Release(act.Key)
			shared = act.Key
			if _, err := os.Stat(filepath.Join(c.public.root, publicBuilds, shared)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("completed build left staging behind: %v", err)
			}
		}
		attempt := t.TempDir()
		var retained string
		act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: *selected, CacheOnly: true,
			ViewRoot: filepath.Join(attempt, "view"), PrivateRoot: attempt,
			RecordPublicEnvironment: func(key string) error { retained = key; return nil }})
		if err != nil {
			t.Fatal(err)
		}
		c.Release(act.Key)
		if act.Key != shared || retained != shared || act.View == nil {
			t.Fatalf("%s did not activate the same retained image: %+v, receipt %q", project, act, retained)
		}
		scopes, artifacts, err := PublicRetention(root, retained)
		if err != nil || !slices.Equal(scopes, []string{contract.RetainedPublicEnvironment}) ||
			!slices.Equal(artifacts, []string{"environment:sha256:" + shared}) || !IsolatedEnvironmentRetained(root, retained) {
			t.Fatalf("%s had unexpected retention evidence: %v %v %v", project, scopes, artifacts, err)
		}
		if payload, err := os.ReadFile(filepath.Join(PublicImageRoot(root), shared, "venv", "payload")); err != nil || string(payload) != "public package\n" {
			t.Fatalf("shared image was not published: %q, %v", payload, err)
		}
	}
	// Extension registration protects the recipe independently of which
	// consuming project's image was built from it.
	sweep.SetNeeded(map[string]string{contract.RegisteredImageProtection(ordinary): "production"})
	if err := sweep.Trim(t.Context(), root, true); err != nil {
		t.Fatal(err)
	}
	if !IsolatedEnvironmentRetained(root, shared) {
		t.Fatal("trim removed the image of a registered recipe")
	}
	sweep.SetNeeded(nil)
	if err := sweep.Trim(t.Context(), root, true); err != nil {
		t.Fatal(err)
	}
	if IsolatedEnvironmentRetained(root, shared) {
		t.Fatal("trim retained an image with no protection")
	}
}

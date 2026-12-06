package bytestore

import (
	"archive/tar"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestOpenRegularRejectsSymlinks(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "actual"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "actual", "file"), []byte("payload"), 0600); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"link": "actual", "file": "actual/file"} {
		if err := os.Symlink(target, filepath.Join(dir, link)); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for _, name := range []string{"file", "link/file", "actual/../file", "../file"} {
		if file, err := OpenRegular(root, name); err == nil {
			file.Close()
			t.Fatalf("opened %q", name)
		}
	}
}

func TestLegacyCaptureHashesTheOpenedFile(t *testing.T) {
	source, captured, dest := t.TempDir(), t.TempDir(), t.TempDir()
	original := []byte(`{"myce_checkpoint":{"generation":2},"value":"first"}`)
	replacement := []byte(`{"myce_checkpoint":{"generation":3},"value":"other"}`)
	name := filepath.Join(source, "save.json")
	for path, data := range map[string][]byte{name: original, name + ".tmp": replacement} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	replaced := false
	ctx := WithProgress(t.Context(), func() {
		if !replaced {
			if err := os.Rename(name+".tmp", name); err != nil {
				t.Fatal(err)
			}
			replaced = true
		}
	})
	save, err := CaptureLegacy(ctx, source, captured, LegacyImplicit, false, nil)
	if err != nil || !replaced || save.Number != 2 || save.Files["save.json"] != RefOf(original) {
		t.Fatalf("captured = %+v, replaced = %v, err = %v", save, replaced, err)
	}
	if err := InstallLegacy(t.Context(), dest, captured, LegacyImplicit, save, 2); err != nil {
		t.Fatal(err)
	}
	marker, err := ReadMarker(dest)
	if err != nil || marker.Checkpoint.Number != 2 {
		t.Fatalf("installed marker = %+v, err = %v", marker, err)
	}
	for name, ref := range marker.Checkpoint.Files {
		if err := VerifyPath(t.Context(), filepath.Join(dest, name), ref); err != nil {
			t.Fatalf("installed file %s: %v", name, err)
		}
	}
	// Only the exact myce_checkpoint.generation key numbers a save; other
	// letter cases are application data, as earlier releases read them.
	for _, data := range []string{`{"MYCE_CHECKPOINT":{"generation":42},"value":"user data"}`, `{"myce_checkpoint":{"Generation":"user data"},"value":1}`} {
		source := t.TempDir()
		if err := os.WriteFile(filepath.Join(source, "payload.json"), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if save, err := CaptureLegacy(t.Context(), source, t.TempDir(), LegacyImplicit, false, nil); err != nil || save.Number != 0 || len(save.Files) != 1 {
			t.Fatalf("capture of %s = %+v, %v; want one file at generation 0", data, save, err)
		}
	}
}

func TestProfileSourceKeepsInTreeSymlinks(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "dir"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "script"), []byte("hello"), 0644); err != nil {
		t.Fatal(err)
	}
	for name, target := range map[string]string{"top": "script", "dir/inner": "../script", "chain": "dir/inner"} {
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	git := func(dir string, args ...string) {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git: %v %s", err, out)
		}
	}
	git(root, "init", "--quiet")
	git(root, "add", ".")
	git(root, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--quiet", "-m", "fixture")
	frozen := filepath.Join(t.TempDir(), "source.tar")
	if _, err := FreezeSource(context.Background(), root, Source{Git: "HEAD"}, frozen); err != nil {
		t.Fatal("in-tree git symlinks refused", err)
	}
	// Workers unpack with the system tar inside the attempt folder.
	out := t.TempDir()
	if b, err := exec.Command("tar", "-xf", frozen, "-C", out).CombinedOutput(); err != nil {
		t.Fatalf("tar: %v %s", err, b)
	}
	for _, name := range []string{"top", "dir/inner", "chain"} {
		if b, err := os.ReadFile(filepath.Join(out, name)); err != nil || string(b) != "hello" {
			t.Fatal("symlink not restored", name, string(b), err)
		}
		if info, err := os.Lstat(filepath.Join(out, name)); err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatal("symlink copied as file", name, err)
		}
	}
	if err := os.Symlink("../outside", filepath.Join(root, "up")); err != nil {
		t.Fatal(err)
	}
	git(root, "add", "up")
	git(root, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--quiet", "-m", "escape")
	if _, err := FreezeSource(context.Background(), root, Source{Git: "HEAD"}, filepath.Join(t.TempDir(), "source.tar")); err == nil {
		t.Fatal("escaping git symlink accepted")
	}
	type entry struct{ name, link string }
	for label, entries := range map[string][]entry{
		"absolute":             {{"abs", "/etc/passwd"}},
		"escape via link":      {{"s", "."}, {"l", "s/.."}},
		"case alias escape":    {{"s", "."}, {"l", "S/.."}},
		"Unicode alias escape": {{"é", "."}, {"l", "e\u0301/.."}},
		"case alias child":     {{"d", "sub"}, {"D/f", ""}},
		"entry beneath link":   {{"d", "sub"}, {"d/f", ""}},
		"loop":                 {{"a", "b"}, {"b", "a"}},
	} {
		snapshot := filepath.Join(t.TempDir(), "snapshot.tar")
		raw, err := os.Create(snapshot)
		if err != nil {
			t.Fatal(err)
		}
		tw := tar.NewWriter(raw)
		for _, e := range entries {
			h := &tar.Header{Name: e.name, Mode: 0777, Typeflag: tar.TypeSymlink, Linkname: e.link}
			if e.link == "" {
				h = &tar.Header{Name: e.name, Mode: 0644, Typeflag: tar.TypeReg}
			}
			if err = tw.WriteHeader(h); err != nil {
				t.Fatal(err)
			}
		}
		if err = tw.Close(); err != nil {
			t.Fatal(err)
		}
		raw.Close()
		if _, err = FreezeSource(context.Background(), root, Source{Snapshot: snapshot}, filepath.Join(t.TempDir(), "source.tar")); err == nil {
			t.Fatal("unsafe snapshot symlink accepted:", label)
		}
	}
}

func TestProfileSourceBoundsBranchingSymlinks(t *testing.T) {
	names := map[string]bool{"a": true}
	links := map[string]string{"a": "."}
	previous := "a"
	for i := 0; i < 35; i++ {
		next := previous + "a"
		names[next] = true
		links[next] = previous + "/" + previous
		previous = next
	}
	if err := ValidateSourceNames(names, links); err == nil {
		t.Fatal("accepted branching path exceeding the OS symlink expansion limit")
	}
}

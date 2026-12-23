package env

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

// writeFixtureImage lays out a self-contained Python image at its
// published path, the way a wheel or isolated build leaves it.
func writeFixtureImage(t *testing.T, c *Cache, r contract.EnvironmentRecipe) marker {
	t.Helper()
	dir := c.envDir(r.Key)
	site := filepath.Join(dir, "venv", "lib", "python3.12", "site-packages")
	// uv's launcher form for any path length: the shell runs the interpreter.
	launcher := []byte("#!/bin/sh\n'''exec' '" + filepath.Join(dir, "venv", "bin", "python") + "' \"$0\" \"$@\"\n' '''\nimport pkg\n")
	module := []byte("value = 1\n")
	record := func(name string, b []byte) string {
		sum := sha256.Sum256(b)
		return fmt.Sprintf("%s,sha256=%s,%d\n", name, base64.RawURLEncoding.EncodeToString(sum[:]), len(b))
	}
	mustWrite(t, filepath.Join(dir, "python", "bin", "python3.12"), []byte("interpreter"), 0755)
	mustWrite(t, filepath.Join(dir, "venv", "pyvenv.cfg"), []byte("home = "+filepath.Join(dir, "python", "bin")+"\n"), 0644)
	mustWrite(t, filepath.Join(dir, "venv", "bin", "tool"), launcher, 0755)
	if err := os.Symlink("../../python/bin/python3.12", filepath.Join(dir, "venv", "bin", "python")); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(site, "pkg", "__init__.py"), module, 0644)
	mustWrite(t, filepath.Join(site, "pkg-1.0.dist-info", "RECORD"),
		[]byte(record("pkg/__init__.py", module)+record("../../../bin/tool", launcher)+"pkg-1.0.dist-info/RECORD,,\n"), 0644)
	m := marker{Key: r.Key, Public: true, WheelRecordsChecked: true, Build: time.Minute,
		Activation: map[string]string{"PATH": "venv/bin", "VIRTUAL_ENV": "venv"}}
	m.Bytes = treeBytes(dir)
	b, _ := json.Marshal(m)
	mustWrite(t, filepath.Join(dir, markerFile), b, 0600)
	if err := checkWheelRecords(t.Context(), dir, m); err != nil {
		t.Fatal(err)
	}
	return m
}

// adoptingShare records the archives a builder keeps for peers.
type adoptingShare struct {
	ImageRecords
	machine string
	adopted *[]string
	queue   *httptest.Server
}

func (a adoptingShare) Machine() string { return a.machine }

func (a adoptingShare) Adopt(_ context.Context, f *os.File) {
	h := sha256.New()
	if _, err := io.Copy(h, io.NewSectionReader(f, 0, 1<<40)); err == nil {
		*a.adopted = append(*a.adopted, fmt.Sprintf("%x", h.Sum(nil)))
	}
}

func queueImageShare(t *testing.T) adoptingShare {
	t.Helper()
	store, err := files.OpenStore(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(store.Handler())
	t.Cleanup(srv.Close)
	return adoptingShare{files.NewTransfer(srv.URL, "", srv.Client()).(ImageRecords), "", new([]string), srv}
}

func sharingCache(t *testing.T, root string, share adoptingShare, run contract.Runner) *Cache {
	c := newCacheWithClock(root, nil, run, contract.SystemClock{})
	share.machine = root
	c.public.images, c.public.shareSlot = share, make(chan struct{}, 1)
	return c
}

func waitForOffers(t *testing.T, c *Cache) {
	t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(time.Millisecond) {
		c.mu.Lock()
		waiting := len(c.offering)
		c.mu.Unlock()
		if waiting == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("image offer did not finish")
		}
	}
}

// #3377: with another machine of its kind in the fleet, the first build is
// the only one. The other machine never asked, runs no installer and so
// needs no package index. A machine of another kind causes no upload.
func TestFirstBuildServesTheNextMachine(t *testing.T) {
	recipe := contract.EnvironmentRecipe{Platform: "cpu", LockFile: wheelPlanFile, Python: "3.12",
		Files: map[string][]byte{wheelPlanFile: []byte("lock-version = '1.0'\ncreated-by = 'uv'\npackages = []\n")}}
	recipe.Key = publicRecipeKey(recipe)
	for name, kind := range map[string]string{"same kind": HostKind(), "another kind": "plan9/mips/4"} {
		t.Run(name, func(t *testing.T) {
			share := queueImageShare(t)
			run := &stepRunner{install: func(s contract.ProcessSpec) error {
				if slices.Contains(s.Command, "venv") {
					prefix := s.Command[len(s.Command)-1]
					mustWrite(t, filepath.Join(prefix, "bin", "python"), nil, 0700)
					mustWrite(t, filepath.Join(prefix, "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
					return os.MkdirAll(filepath.Join(prefix, "lib", "python3.12", "site-packages"), 0700)
				}
				return nil
			}}
			idle := &stepRunner{}
			first := sharingCache(t, filepath.Join(t.TempDir(), "a"), share, run)
			second := sharingCache(t, filepath.Join(t.TempDir(), "b"), share, idle)
			for machine, kind := range map[string]string{first.root: HostKind(), second.root: kind} {
				body, _ := json.Marshal(contract.Holdings{Machine: machine, Session: "s", Kind: kind, Version: contract.HoldingsVersion(nil, nil)})
				resp, err := share.queue.Client().Post(share.queue.URL+"/api/files/holdings", "application/json", bytes.NewReader(body))
				if err != nil || resp.StatusCode != 200 {
					t.Fatalf("report %s: %v %v", machine, resp, err)
				}
				resp.Body.Close()
			}
			act, err := first.public.preparePublic(t.Context(), contract.EnvRequest{Recipe: recipe})
			if err != nil {
				t.Fatal(err)
			}
			waitForOffers(t, first.public)
			first.public.Release(act.Key)
			if name == "another kind" {
				if record, _, err := share.GetEnvironmentImage(t.Context(), sharedImageID(recipe)); err != nil || record.Published() {
					t.Fatalf("uploaded an image no other machine can run: %+v, %v", record, err)
				}
				return
			}
			act, err = second.public.preparePublic(t.Context(), contract.EnvRequest{Recipe: recipe})
			if err != nil {
				t.Fatal(err)
			}
			second.public.Release(act.Key)
			if len(run.starts) == 0 || len(idle.starts) != 0 {
				t.Fatalf("installer steps: first machine %v, second %v", run.starts, idle.starts)
			}
		})
	}
}

// #3377: a machine that needs an image asks for it; the machine that built
// it, after asking for it too, publishes it on its next use; the asker
// then starts from it without running an installer, and keeps it only once
// its relocated copy packs to the published tree digest. Nobody uploads an
// image no other machine asked for.
func TestPeerBuiltImageInstallsWithoutInstaller(t *testing.T) {
	share := queueImageShare(t)
	recipe := contract.EnvironmentRecipe{Platform: "cpu", LockFile: wheelPlanFile, Python: "3.12",
		Files: map[string][]byte{wheelPlanFile: []byte("lock-version = '1.0'\ncreated-by = 'uv'\npackages = []\n")}}
	recipe.Key = publicRecipeKey(recipe)
	id := sharedImageID(recipe)

	builder := sharingCache(t, filepath.Join(t.TempDir(), "a"), share, &stepRunner{})
	if _, ok := builder.public.fetchImage(t.Context(), contract.EnvRequest{Recipe: recipe}, io.Discard); ok {
		t.Fatal("fetched before anything was built")
	}
	if err := builder.public.offer(t.Context(), recipe, writeFixtureImage(t, builder.public, recipe)); err != nil {
		t.Fatal(err)
	}
	if record, _, _ := share.GetEnvironmentImage(t.Context(), id); record.Published() {
		t.Fatal("published an image only its builder asked for")
	}

	run := &stepRunner{}
	peer := sharingCache(t, filepath.Join(t.TempDir(), "a-longer-path-for-the-peer-cache"), share, run)
	if _, ok := peer.public.fetchImage(t.Context(), contract.EnvRequest{Recipe: recipe}, io.Discard); ok {
		t.Fatal("fetched before anything was published")
	}
	if record, found, _ := share.GetEnvironmentImage(t.Context(), id); !found || record.Published() || len(record.WantedBy) != 2 {
		t.Fatalf("miss did not ask for the image: %+v, %v", record, found)
	}
	// The builder's next job using the image publishes it in the background.
	use, err := builder.public.preparePublic(t.Context(), contract.EnvRequest{Recipe: recipe})
	if err != nil {
		t.Fatal(err)
	}
	waitForOffers(t, builder.public)
	builder.public.Release(use.Key)
	published, _, _ := share.GetEnvironmentImage(t.Context(), id)
	if !published.Published() || len(published.Tree) != 64 {
		t.Fatalf("wanted image not published: %+v", published)
	}
	if *share.adopted == nil || (*share.adopted)[0] != published.Archive.SHA256 {
		t.Fatalf("builder kept %v for peers; published %s", *share.adopted, published.Archive.SHA256)
	}

	admission := &sweeper{}
	peer.public.sweep = admission
	logs := &bytes.Buffer{}
	act, err := peer.public.preparePublic(t.Context(), contract.EnvRequest{Recipe: recipe, Logs: logs})
	if err != nil {
		t.Fatalf("prepare: %v\n%s", err, logs)
	}
	defer peer.public.Release(act.Key)
	if len(run.starts) != 0 {
		t.Fatalf("peer ran installer steps %v", run.starts)
	}
	var publishedMarker marker
	if err := json.Unmarshal(published.Marker, &publishedMarker); err != nil {
		t.Fatal(err)
	}
	wantBytes := uint64(published.Archive.SizeBytes) + publishedMarker.Bytes
	if len(admission.needs) != 1 || admission.needs[0] != wantBytes {
		t.Fatalf("peer reserved %v, want %d bytes for its archive and tree", admission.needs, wantBytes)
	}
	if !strings.Contains(logs.String(), "fetched verified image") {
		t.Fatalf("logs = %s", logs)
	}
	dir := peer.public.envDir(recipe.Key)
	got, err := readMarker(dir)
	if err != nil || got.Key != recipe.Key || got.Build != time.Minute {
		t.Fatalf("installed marker = %+v, %v", got, err)
	}
	cfg, _ := os.ReadFile(filepath.Join(dir, "venv", "pyvenv.cfg"))
	tool, _ := os.ReadFile(filepath.Join(dir, "venv", "bin", "tool"))
	if !bytes.Contains(cfg, []byte(dir)) || !bytes.Contains(tool, []byte("'"+filepath.Join(dir, "venv", "bin", "python")+"'")) {
		t.Fatalf("not relocated: %q %q", cfg, tool)
	}
	if err := checkWheelRecords(t.Context(), dir, got); err != nil {
		t.Fatal(err)
	}
	again, err := packImage(t.Context(), dir, dir, io.Discard)
	if err != nil || again != published.Tree {
		t.Fatalf("installed image packs to %s, %v; published %s", again, err, published.Tree)
	}
}

// A publication that does not pack back to its digest is a miss: nothing
// is installed and the caller builds instead.
func TestUnverifiedImageIsAMiss(t *testing.T) {
	share := queueImageShare(t)
	recipe := contract.EnvironmentRecipe{Platform: "cpu", Key: strings.Repeat("c", 64)}
	builder := sharingCache(t, filepath.Join(t.TempDir(), "a"), share, &stepRunner{})
	m := writeFixtureImage(t, builder.public, recipe)
	ref, _, err := builder.public.publishImage(t.Context(), recipe, m)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(m)
	forged := contract.EnvironmentImage{Archive: ref, Tree: strings.Repeat("d", 64), Marker: b}
	if err := share.PutEnvironmentImage(t.Context(), sharedImageID(recipe), forged); err != nil {
		t.Fatal(err)
	}
	peer := sharingCache(t, filepath.Join(t.TempDir(), "b"), share, &stepRunner{})
	if _, ok := peer.public.fetchImage(t.Context(), contract.EnvRequest{Recipe: recipe}, io.Discard); ok {
		t.Fatal("installed an image whose tree digest differs")
	}
	for _, path := range []string{peer.public.envDir(recipe.Key), filepath.Join(peer.public.root, publicBuilds, recipe.Key)} {
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			t.Fatalf("%s left behind: %v", path, err)
		}
	}
	other := recipe
	other.Platform = "cuda"
	if _, ok := peer.public.fetchImage(t.Context(), contract.EnvRequest{Recipe: other}, io.Discard); ok {
		t.Fatal("fetched an image built for another platform")
	}
}

func TestPackRefusesImagesThatAreNotRelocatable(t *testing.T) {
	for name, damage := range map[string]func(dir string){
		"absolute link": func(dir string) {
			os.Remove(filepath.Join(dir, "venv", "bin", "python"))
			os.Symlink("/usr/bin/python3", filepath.Join(dir, "venv", "bin", "python"))
		},
		"own path in data": func(dir string) {
			mustWrite(t, filepath.Join(dir, "venv", "share", "paths.txt"), []byte("prefix="+dir+"\n"), 0644)
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCacheWithClock(t.TempDir(), nil, &stepRunner{}, contract.SystemClock{})
			recipe := contract.EnvironmentRecipe{Key: strings.Repeat("e", 64)}
			writeFixtureImage(t, c.public, recipe)
			dir := c.public.envDir(recipe.Key)
			damage(dir)
			if _, err := packImage(t.Context(), dir, dir, io.Discard); err == nil {
				t.Fatal("packed an image that names a path outside itself")
			}
		})
	}
}

func TestUnpackStaysInsideTheImage(t *testing.T) {
	for name, entries := range map[string][]tar.Header{
		"parent path":     {{Name: "../escape", Typeflag: tar.TypeReg}},
		"escaping link":   {{Name: "up", Typeflag: tar.TypeSymlink, Linkname: "../.."}},
		"absolute link":   {{Name: "abs", Typeflag: tar.TypeSymlink, Linkname: "/etc"}},
		"device":          {{Name: "dev", Typeflag: tar.TypeChar}},
		"marker override": {{Name: markerFile, Typeflag: tar.TypeReg}},
	} {
		t.Run(name, func(t *testing.T) {
			var b bytes.Buffer
			tw := tar.NewWriter(&b)
			for _, h := range entries {
				if err := tw.WriteHeader(&h); err != nil {
					t.Fatal(err)
				}
			}
			tw.Close()
			parent := t.TempDir()
			if err := unpackImage(t.Context(), &b, filepath.Join(parent, "image")); err == nil {
				t.Fatal("unpacked an entry that leaves the image")
			}
			if _, err := os.Lstat(filepath.Join(parent, "escape")); !os.IsNotExist(err) {
				t.Fatalf("escaped: %v", err)
			}
		})
	}
}

// Identical package files are stored once per host: a newly published
// image links to the copies another image holds, and keeps them when
// that image is evicted. Files naming the image's own path stay its own.
func TestImagesStoreSharedFilesOnce(t *testing.T) {
	c := newCacheWithClock(t.TempDir(), nil, &stepRunner{}, contract.SystemClock{})
	first := contract.EnvironmentRecipe{Key: strings.Repeat("1", 64)}
	second := contract.EnvironmentRecipe{Key: strings.Repeat("2", 64)}
	writeFixtureImage(t, c.public, first)
	writeFixtureImage(t, c.public, second)
	stage := filepath.Join(c.public.root, publicBuilds, second.Key)
	if err := os.MkdirAll(filepath.Dir(stage), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(c.public.envDir(second.Key), stage); err != nil {
		t.Fatal(err)
	}
	saved, err := c.public.linkSharedFiles(t.Context(), stage)
	if err != nil || saved != uint64(len("interpreter")+len("value = 1\n")) {
		t.Fatalf("saved %d bytes, %v", saved, err)
	}
	inode := func(path string) os.FileInfo {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return info
	}
	module := filepath.Join("venv", "lib", "python3.12", "site-packages", "pkg", "__init__.py")
	if !os.SameFile(inode(filepath.Join(stage, module)), inode(filepath.Join(c.public.envDir(first.Key), module))) {
		t.Fatal("identical package file stored twice")
	}
	cfg := filepath.Join("venv", "pyvenv.cfg")
	if os.SameFile(inode(filepath.Join(stage, cfg)), inode(filepath.Join(c.public.envDir(first.Key), cfg))) {
		t.Fatal("linked a file that names its image's path")
	}
	if err := os.RemoveAll(c.public.envDir(first.Key)); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(stage, module)); err != nil || string(b) != "value = 1\n" {
		t.Fatalf("after evicting the other image: %q, %v", b, err)
	}
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

func TestProfileSharedInputsRetainReferencesWithoutNASUploads(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, ".mycelium", "profiles")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "source"), 0700); err != nil {
		t.Fatal(err)
	}
	local := filepath.Join(root, "runtime.tar")
	if err := os.WriteFile(local, []byte("runtime"), 0600); err != nil {
		t.Fatal(err)
	}
	profile := `name: shared
project: test
class: experiment
source: {directory: source}
run: {command: [true]}
needs: {cpu_cores: 1, memory_gb: 1}
targets: [{os: linux, arch: amd64, platform: cpu}]
check: [true]
shared_inputs:
  runtime: {local: runtime.tar, archive: tar, unpacked_bytes: 100}
  original: {nas: media/original.mov, sha256: "` + strings.Repeat("0", 64) + `", size_bytes: 2000000000}
`
	path := filepath.Join(dir, "shared.yaml")
	if err := os.WriteFile(path, []byte(profile), 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(refuseProfilePreparation))
	defer server.Close()
	var out bytes.Buffer
	err := runProfile(context.Background(), path, nil, nil, "shared", "", "", server.URL, "test", &out, io.Discard)
	if exitCode(err) != 69 {
		t.Fatal(err)
	}
	var receipt profileReceipt
	if err = json.Unmarshal(out.Bytes(), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.Spec.SharedInputs["runtime"].Local != "" || receipt.Spec.SharedInputs["runtime"].SHA256 == "" {
		t.Fatal("local shared input not lowered")
	}
	if len(receipt.Spec.Files) != 1 || len(receipt.Uploads) != 2 || len(receipt.Spec.StoredInputFiles()) != 2 {
		t.Fatal("NAS input uploaded or local input copied per-job", receipt)
	}
	if strings.Contains(receipt.Spec.Run.Command[2], "runtime.tar") || strings.Contains(receipt.Spec.Run.Command[2], "original.mov") {
		t.Fatal("shared input copied by wrapper")
	}
	if err = receipt.Spec.Validate(); err != nil {
		t.Fatal(err)
	}
	// A retained explicit key needs neither source nor local import on replay.
	if err = os.Remove(local); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err = runProfile(context.Background(), path, nil, nil, "shared", "", "", server.URL, "test", &out, io.Discard); exitCode(err) != 69 {
		t.Fatal(err)
	}
	{
		source := filepath.Join(root, "source")
		if err := os.WriteFile(filepath.Join(source, "tool"), []byte("source helper"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "replacement"), []byte("explicit replacement"), 0600); err != nil {
			t.Fatal(err)
		}
		profile := `name: fixture
project: test
class: experiment
source: {directory: source}
inputs: {tool: replacement}
run: {command: [sh, tool]}
needs: {cpu_cores: 1, memory_gb: 1}
targets: [{os: darwin, arch: arm64, platform: cpu}]
check: [true]
`
		file := filepath.Join(dir, "fixture.yaml")
		if err := os.WriteFile(file, []byte(profile), 0600); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		err := runProfile(context.Background(), file, nil, nil, "legacy-prelaunch", "", "", server.URL, "fixture", &out, io.Discard)
		if exitCode(err) != 69 {
			t.Fatal(err, out.String())
		}
		var receipt profileReceipt
		if err := json.Unmarshal(out.Bytes(), &receipt); err != nil {
			t.Fatal(err)
		}
		if !receipt.Spec.PrepareSource || strings.Contains(strings.Join(receipt.Spec.Run.Command, " "), "tar -xf") {
			t.Fatal("source hidden until payload launch", receipt.Spec.Run)
		}
		if _, ok := receipt.Spec.Files["tool"]; !ok {
			t.Fatal("explicit input lost its replacement destination", receipt.Spec.Files)
		}
		if _, ok := receipt.Uploads["files/tool"]; !ok {
			t.Fatal("input upload not bound to destination", receipt.Uploads)
		}
	}
}

func TestProfileSharedInputsComposeWithPerItemIdentity(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{".mycelium/profiles", "source"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	write := func(name, data string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("runtime", "shared bytes")
	write("common", "private bytes")
	write("item", "first item")
	profile := `name: shared-items
project: test
class: experiment
source: {directory: source}
run: {command: [true]}
inputs: {shared/runtime: common}
shared_inputs: {runtime: {local: runtime}}
needs: {cpu_cores: 1, memory_gb: 1}
targets: [{os: linux, arch: amd64, platform: cpu}]
check: [true]
`
	path := filepath.Join(root, ".mycelium", "profiles", "shared.yaml")
	server := httptest.NewServer(http.HandlerFunc(refuseProfilePreparation))
	defer server.Close()
	invoke := func(arg string) profileReceipt {
		t.Helper()
		var out bytes.Buffer
		err := runProfile(context.Background(), path, []string{arg}, map[string]string{"item": "item"}, "", "", "", server.URL, "test", &out, io.Discard)
		if exitCode(err) != 69 {
			t.Fatalf("prepare: %v %s", err, out.String())
		}
		var r profileReceipt
		if err := json.Unmarshal(out.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	write(".mycelium/profiles/shared.yaml", profile)
	first := invoke("first")
	private := first.Spec.Files["shared/runtime"]
	if private.SHA256 == "" || private.SHA256 == first.Spec.SharedInputs["runtime"].SHA256 {
		t.Fatal("shared and private input identities collided")
	}
	if again := invoke("first"); again.Key != first.Key {
		t.Fatal("identical inputs did not adopt saved intent")
	}
	write("item", "second item")
	item := invoke("second")
	if item.Key == first.Key || item.Spec.ProfileMemory != first.Spec.ProfileMemory {
		t.Fatal("item change must rerun while retaining common memory identity")
	}
	write("runtime", "changed shared bytes")
	shared := invoke("second")
	if shared.Key == item.Key || shared.Spec.ProfileMemory == item.Spec.ProfileMemory {
		t.Fatal("shared data change must change both execution and common memory identity")
	}
	write(".mycelium/profiles/shared.yaml", profile+"memory_class: per_item\n")
	perItem := invoke("second")
	perArgs := invoke("different")
	write("item", "third item")
	perFile := invoke("second")
	if perItem.Spec.ProfileMemory == perArgs.Spec.ProfileMemory || perItem.Spec.ProfileMemory == perFile.Spec.ProfileMemory {
		t.Fatal("per_item must still distinguish arguments and item content with shared inputs")
	}
}

func TestProfileLocalSharedInputIdentity(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{".mycelium/profiles", "source"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "runtime"), []byte("runtime"), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := myce.IdentifyFile(filepath.Join(root, "runtime"))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, ".mycelium/profiles/test.yaml")
	server := httptest.NewServer(http.HandlerFunc(refuseProfilePreparation))
	defer server.Close()
	for _, tc := range []struct{ name, hash, size, want string }{
		{"derive size", ref.SHA256, "", ""},
		{"hash mismatch", strings.Repeat("0", 64), "", "shared input runtime: sha256 differs"},
		{"size mismatch", ref.SHA256, ", size_bytes: 99", "shared input runtime: size differs"},
		{"size mismatch without hash", "", ", size_bytes: 99", "shared input runtime: size differs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profile := `name: shared
project: test
class: experiment
source: {directory: source}
run: {command: [true]}
needs: {cpu_cores: 1, memory_gb: 1}
targets: [{os: linux, arch: amd64, platform: cpu}]
check: [true]
shared_inputs: {runtime: {local: runtime, sha256: "` + tc.hash + `"` + tc.size + `}}
`
			if err := os.WriteFile(path, []byte(profile), 0600); err != nil {
				t.Fatal(err)
			}
			req, findings, err := authoring.ResolveInput(path, "", "", true)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "derive size" && (len(findings.Findings) != 0 || req.Spec.SharedInputs["runtime"].SizeBytes != ref.SizeBytes) {
				t.Fatalf("resolve: %+v %+v", req.Spec.SharedInputs, findings)
			}
			if tc.want != "" && (len(findings.Findings) != 1 || !strings.Contains(findings.Findings[0].Problem, tc.want)) {
				t.Fatalf("resolve: %+v", findings)
			}
			var out bytes.Buffer
			err = runProfile(context.Background(), path, nil, nil, "", "", "", server.URL, "test", &out, io.Discard)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("got %v", err)
				}
				return
			}
			if exitCode(err) != 69 {
				t.Fatalf("prepare: %v", err)
			}
			var receipt profileReceipt
			if err := json.Unmarshal(out.Bytes(), &receipt); err != nil {
				t.Fatal(err)
			}
			if got := receipt.Spec.SharedInputs["runtime"]; got.SHA256 != ref.SHA256 || got.SizeBytes != ref.SizeBytes {
				t.Fatalf("identity: %+v", got)
			}
		})
	}
}

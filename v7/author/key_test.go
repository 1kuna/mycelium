package author

import (
	"encoding/json"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

// testdata/golden/r677.json was recorded once by running r6.77's own
// authoring code (internal/authoring) over the fixtures in
// testdata/golden/projects with the cases in cases.json. Every entry must
// lower to the same submission key, intent, wire spec and frozen extension
// identity, so a consumer's repeat after the cutover returns its imported job.

type goldenCase struct {
	Name, Project, Adapter, Entry, Key string
	Git                                bool
	Args                               []string
	Inputs                             map[string]string
	Class, Deadline, Supersedes        *string
	Platform                           *string
}

type goldenRecord struct {
	Key              string          `json:"key"`
	Intent           string          `json:"intent"`
	Spec             json.RawMessage `json:"spec"`
	Uploads          []string        `json:"uploads"`
	ExtensionDigest  string          `json:"extension_digest"`
	ExtensionVersion string          `json:"extension_version"`
	Error            string          `json:"error"`
}

func readGolden(t *testing.T) map[string]goldenRecord {
	t.Helper()
	var r map[string]goldenRecord
	b, err := os.ReadFile("testdata/golden/r677.json")
	if err == nil {
		err = json.Unmarshal(b, &r)
	}
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// project copies a fixture with fixed modes (scripts executable) and, for
// Git cases, commits it.
func project(t *testing.T, name string, commit bool) string {
	t.Helper()
	root := t.TempDir()
	src := filepath.Join("testdata", "golden", "projects", name)
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		dst := filepath.Join(root, rel)
		if d.IsDir() {
			return os.MkdirAll(dst, 0755)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		mode := os.FileMode(0644)
		if strings.HasSuffix(p, ".sh") {
			mode = 0755
		}
		if err = os.WriteFile(dst, b, mode); err == nil {
			err = os.Chmod(dst, mode)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if commit {
		for _, args := range [][]string{{"init", "-q"}, {"add", "-A"}, {"-c", "user.name=f", "-c", "user.email=f@example.invalid", "commit", "-q", "-m", "f"}} {
			cmd := exec.Command("git", args...)
			cmd.Dir = root
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatal(string(out), err)
			}
		}
	}
	return root
}

func canonical(t *testing.T, v any) any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestEntryKeysMatchR677(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	golden := readGolden(t)
	var cases []goldenCase
	b, err := os.ReadFile("testdata/golden/cases.json")
	if err == nil {
		err = json.Unmarshal(b, &cases)
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			want := golden[c.Name]
			if want.Key == "" {
				t.Fatalf("no recorded key: %s", want.Error)
			}
			t.Chdir(project(t, c.Project, c.Git))
			overrides := contract.Overrides{Platform: c.Platform, Class: c.Class, Deadline: c.Deadline,
				Supersedes: c.Supersedes, Key: c.Key, Args: c.Args, Inputs: c.Inputs}
			sub, release := freezeEntry(t, c.Adapter, c.Entry, overrides)
			var r receipt
			if err := readJSON(sub.Receipt, &r); err != nil {
				t.Fatal(err)
			}
			if sub.Spec.SubmissionKey != want.Key || r.Key != want.Key || r.Intent != want.Intent {
				t.Fatalf("key %s intent %s; r6.77 key %s intent %s", sub.Spec.SubmissionKey, r.Intent, want.Key, want.Intent)
			}
			var old any
			if err := json.Unmarshal(want.Spec, &old); err != nil {
				t.Fatal(err)
			}
			// Only a platform chosen by hand says more than r6.77 did.
			if sub.Spec.OnlyPlatform != (c.Platform != nil && *c.Platform != "") {
				t.Fatalf("chosen platform: %t", sub.Spec.OnlyPlatform)
			}
			plain := sub.Spec
			plain.OnlyPlatform = false
			if got := canonical(t, plain); !reflect.DeepEqual(got, old) {
				g, _ := json.MarshalIndent(got, "", " ")
				w, _ := json.MarshalIndent(old, "", " ")
				t.Fatalf("wire spec differs\nv7:    %s\nr6.77: %s", g, w)
			}
			uploads := slices.Sorted(maps.Keys(r.Uploads))
			if !slices.Equal(uploads, want.Uploads) {
				t.Fatalf("uploads %v, r6.77 %v", uploads, want.Uploads)
			}
			x := sub.Extension
			if (x != nil || want.ExtensionDigest != "") && (x == nil || x.Digest != want.ExtensionDigest || x.Version != want.ExtensionVersion) {
				t.Fatalf("extension %+v, r6.77 %s %s", x, want.ExtensionVersion, want.ExtensionDigest)
			}
			// A repeat finds the receipt and returns the same frozen spec.
			release()
			again, _ := freezeEntry(t, c.Adapter, c.Entry, overrides)
			if again.Receipt != sub.Receipt || !reflect.DeepEqual(canonical(t, again.Spec), canonical(t, sub.Spec)) {
				t.Fatalf("repeat: %s", again.Receipt)
			}
		})
	}
}

func TestBatchMatchesR677(t *testing.T) {
	golden := readGolden(t)
	paths, _ := filepath.Glob("testdata/golden/batch/*.yaml")
	if len(paths) == 0 {
		t.Fatal("no batch fixtures")
	}
	for _, p := range paths {
		want := golden["batch/"+filepath.Base(p)]
		sub, err := Batch(p)
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		var old any
		if err := json.Unmarshal(want.Spec, &old); err != nil {
			t.Fatal(err)
		}
		if got := canonical(t, sub.Spec); !reflect.DeepEqual(got, old) {
			g, _ := json.Marshal(got)
			t.Errorf("%s: v7 %s\nr6.77 %s", p, g, want.Spec)
		}
	}
}

func TestCheckReportsOversizedSpecBeforeProbing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "-adapter [ready] é")
	// A large accidental paste may also make the document malformed.
	data := []byte("# " + strings.Repeat("x", maxDocument) + "\nentries: [\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	readers := map[string]func() error{
		"check":      func() error { return Check(path, "test") },
		"batch":      func() error { _, err := Batch(path); return err },
		"entry list": func() error { _, err := AdapterEntries(path); return err },
		"entry":      func() error { _, _, err := readEntry(t.Context(), path, "test", nil); return err },
	}
	for name, read := range readers {
		if err := read(); err == nil || !strings.Contains(err.Error(), "document exceeds 1 MiB") {
			t.Errorf("%s: %v", name, err)
		}
	}
	spec := "project: fixture\nentries:\n  test:\n    run: {command: [true]}\n# "
	atLimit := spec + strings.Repeat("x", maxDocument-len(spec))
	if err := os.WriteFile(path, []byte(atLimit), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Check(path, "test"); err != nil {
		t.Fatalf("spec at the size limit: %v", err)
	}
}

// Every adapter r6.77 refuses is refused, and unknown fields never pass.
func TestAdapterRefusalsMatchR677(t *testing.T) {
	golden := readGolden(t)
	paths, _ := filepath.Glob("testdata/golden/refuse/*.yaml")
	for _, p := range paths {
		if filepath.Base(p) == "pin-reason.yaml" {
			continue // a reason no longer needs a category prefix
		}
		want := golden["refuse/"+filepath.Base(p)]
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := decodeAdapter(b); (err != nil) != (want.Error != "") {
			t.Errorf("%s: v7 %v, r6.77 %q", p, err, want.Error)
		}
	}
}

func TestAdapterPinNeedsOnlyAReason(t *testing.T) {
	fixture, err := os.ReadFile("testdata/golden/refuse/pin-reason.yaml")
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := decodeAdapter(fixture)
	if err != nil {
		t.Fatal(err)
	}
	entry := adapter.Entries["e"]
	if !slices.Equal(entry.AllowedMachines, []string{"h"}) || entry.RequirementReasons["host"] != "because" {
		t.Fatalf("pin was not preserved: %+v", entry.Spec)
	}
	for _, empty := range []string{"", "   "} {
		doc := strings.Replace(string(fixture), "reason: because", "reason: '"+empty+"'", 1)
		if _, err := decodeAdapter([]byte(doc)); err == nil || !strings.Contains(err.Error(), "advanced.pin.reason is required") {
			t.Errorf("blank reason %q: %v", empty, err)
		}
	}
}

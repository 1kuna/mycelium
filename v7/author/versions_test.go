package author

import (
	"strings"
	"testing"
)

// The project's own file decides the version. This machine's stands only when
// the file allows it.
func TestProjectVersions(t *testing.T) {
	for _, tc := range []struct {
		pkg, here string
		files     map[string]string
		dirs      []string
		want      string
	}{
		{"go-cgo", "1.25.6", map[string]string{"go.mod": "module x\n\ngo 1.26.7\n"}, nil, ">=1.26.7,<1.27.0"},
		{"go-cgo", "1.27.1", map[string]string{"go.mod": "module x\n\ngo 1.26.7\n"}, nil, ">=1.27.0,<1.28.0"},
		{"go-cgo", "1.26.9", map[string]string{"go.mod": "module x\n\ngo 1.24\n\ntoolchain go1.26.7\n"}, nil, ">=1.26.7,<1.27.0"},
		{"go-cgo", "", map[string]string{"go.work": "go 1.27.0\n", "svc/go.mod": "go 1.26\n"}, []string{"svc", "."}, ">=1.27.0,<1.28.0"},
		{"go-cgo", "1.25.6", map[string]string{"a.go": ""}, nil, ""},
		{"nodejs", "26.8.1", map[string]string{".nvmrc": "v22.3.1\n", "package.json": `{"engines":{"node":">=26"}}`}, nil, ">=22.3.1,<23.0.0"},
		{"nodejs", "26.8.1", map[string]string{"package.json": `{"engines":{"node":"^20.9 || >=22.1 <25"}}`}, nil, ">=20.9.0,<21.0.0"},
		{"nodejs", "22.8.1", map[string]string{"package.json": `{"engines":{"node":"20.x || >=22"}}`}, nil, ">=22.0.0,<23.0.0"},
		{"nodejs", "26.8.1", map[string]string{"package.json": `{"engines":{"node":"18 - 20"}}`}, nil, ">=18.0.0,<19.0.0"},
		{"nodejs", "26.8.1", map[string]string{".nvmrc": "lts/*"}, nil, ">=26.0.0,<27.0.0"},
		{"nodejs", "26.8.1", map[string]string{".node-version": "26", "web/.node-version": "24"}, []string{"web", "."}, ">=24.0.0,<25.0.0"},
		{"python", "3.9.6", map[string]string{"pyproject.toml": "[project]\nrequires-python = '>=3.11,<3.14'\n"}, nil, ">=3.11.0,<3.12.0"},
		{"python", "3.12.4", map[string]string{"pyproject.toml": "[project]\nrequires-python = '~=3.11'\n"}, nil, ">=3.12.0,<3.13.0"},
		{"python", "3.12.2", map[string]string{"pyproject.toml": "[project]\nrequires-python = '~=3.11.4'\n"}, nil, ">=3.11.4,<3.12.0"},
		{"python", "3.12.4", map[string]string{".python-version": "3.13.0rc1\n"}, nil, ">=3.13.0,<3.14.0"},
		{"python", "3.12.4", map[string]string{".tool-versions": "nodejs 22.1.0\npython 3.11.9\n"}, nil, ">=3.11.9,<3.12.0"},
		{"rust", "1.90.0", map[string]string{"rust-toolchain.toml": "[toolchain]\nchannel = '1.80.1'\n", "Cargo.toml": "[package]\nrust-version = '1.70'\n"}, nil, ">=1.80.1,<1.81.0"},
		{"rust", "1.60.0", map[string]string{"Cargo.toml": "[package]\nrust-version = { workspace = true }\n[workspace.package]\nrust-version = '1.70'\n"}, nil, ">=1.70.0,<1.71.0"},
		{"rust", "1.90.0", map[string]string{"rust-toolchain": "stable\n"}, nil, ""},
		{"rust", "1.90.0", map[string]string{"rust-toolchain": "nightly-2026-01-01\n"}, nil, "nightly-2026-01-01"},
	} {
		dir := t.TempDir()
		writeFiles(t, dir, tc.files)
		if tc.dirs == nil {
			tc.dirs = []string{"."}
		}
		got := ""
		if r := requested(dir, tc.pkg, tc.dirs); r != nil {
			here, _ := parseVersion(tc.here)
			if got = r.exotic; got == "" {
				got = r.choose(tc.pkg, here).String()
			}
		}
		if got != tc.want {
			t.Errorf("%s %s with %v: %q, want %q", tc.pkg, tc.here, tc.files, got, tc.want)
		}
	}
	if got := workDirs([]string{"go.mod", "web/app/a.test.js", "svc/x/a.go"}, "cd web/app && npm test ./svc/x/...", "cd svc"); strings.Join(got, " ") != "web/app web svc/x svc ." {
		t.Errorf("folders %q", got)
	}
}

func TestNodeCaretBelowOne(t *testing.T) {
	for _, tc := range []struct {
		constraint string
		want       string
	}{
		{"^0.2.3", ">=0.2.3,<0.3.0"},
		{"^0.0.3", ">=0.0.3,<0.0.4"},
		{"^0.0", ">=0.0.0,<0.1.0"},
		{"^0", ">=0.0.0,<1.0.0"},
	} {
		spans := parseRange("nodejs", tc.constraint)
		if len(spans) != 1 || spans[0].String() != tc.want {
			t.Errorf("%s: %v, want %s", tc.constraint, spans, tc.want)
		}
	}
}

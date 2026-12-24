package env

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestToolProbeIncludesCompilerFrontend(t *testing.T) {
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	lib := filepath.Join(root, "libexec", "gcc", "example", "13")
	for _, dir := range []string{bin, lib} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	driver := "cc"
	if runtime.GOOS == "windows" {
		driver += ".exe"
	}
	t.Setenv("PATH", bin)
	if err := os.WriteFile(filepath.Join(bin, driver), []byte("unchanged driver"), 0755); err != nil {
		t.Fatal(err)
	}
	var probe ToolProbe
	frontend := filepath.Join(lib, "cc1")
	version := func(contents string) string {
		t.Helper()
		if err := os.WriteFile(frontend, []byte(contents), 0755); err != nil {
			t.Fatal(err)
		}
		return probe.Versions(t.Context(), ToolCheck{Names: []string{"cc"}})["cc"]
	}
	first, second := version("first"), version("second")
	if first == "" || second == "" || first == second {
		t.Fatalf("compiler frontend change: %q -> %q", first, second)
	}
}

func TestNativeCompilerOutsideServicePath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix compiler layout")
	}
	// Match the path normalization used by filepath.Join below even
	// when TMPDIR contains repeated separators.
	root := filepath.Clean(t.TempDir())
	service := t.TempDir()
	t.Setenv("PATH", service)
	roots := []string{"", filepath.Join(root, "removed"), root}
	probe := linuxToolProbe(roots, roots)
	for name, sdk := range map[string]string{"nvcc": root, "icpx": filepath.Join(root, "compiler", "latest")} {
		bin := filepath.Join(sdk, "bin")
		if err := os.MkdirAll(bin, 0755); err != nil {
			t.Fatal(err)
		}
		tools := ToolCheck{Names: []string{name}}
		if _, ok := probe.Versions(t.Context(), tools)[name]; ok {
			t.Fatalf("advertised missing %s", name)
		}
		if err := os.WriteFile(filepath.Join(bin, name), []byte("driver"), 0755); err != nil {
			t.Fatal(err)
		}
		revision := probe.Versions(t.Context(), tools)[name]
		job := map[string]string{"PATH": service}
		probe.Activate(job, tools.Names)
		if revision == "" || job["PATH"] != joinPath(service, bin) || !strings.HasPrefix(job["LD_LIBRARY_PATH"], sdk) {
			t.Fatalf("%s missing at launch: %v", name, job)
		}
		if probe.PathConflict(job["PATH"], tools.Names) != "" || probe.PathConflict(service, tools.Names) != name {
			t.Fatal("expected only the activated PATH to match inventory")
		}
		shadow := t.TempDir()
		if err := os.WriteFile(filepath.Join(shadow, hostTools[name]), []byte("other tool"), 0755); err != nil {
			t.Fatal(err)
		}
		if probe.PathConflict(joinPath(shadow, job["PATH"]), tools.Names) != hostTools[name] {
			t.Fatal("the job could change the compiler's host tools")
		}
		if name == "icpx" {
			if err := os.Mkdir(filepath.Join(bin, "compiler"), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(bin, "compiler", "llvm-link"), []byte("new linker"), 0755); err != nil {
				t.Fatal(err)
			}
			next := probe.Versions(t.Context(), tools)[name]
			if next == "" || next == revision {
				t.Fatal("SYCL linker changed without invalidating the comparison")
			}
			revision = next
		}
		if err := os.WriteFile(filepath.Join(service, name), []byte("operator's driver"), 0755); err != nil {
			t.Fatal(err)
		}
		job = map[string]string{"PATH": service}
		probe.Activate(job, tools.Names)
		if next := probe.Versions(t.Context(), tools)[name]; next == "" || next == revision || len(job) != 1 || job["PATH"] != service {
			t.Fatalf("service PATH lost priority for %s", name)
		}
	}
}

// Every Mac has /usr/bin/xcodebuild. Only one with a full Xcode can run it,
// also while the Command Line Tools stay the machine's choice.
func TestXcodeLauncherNeedsXcode(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS launchers")
	}
	t.Setenv("PATH", "/usr/bin")
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	commandLine, xcode := filepath.Join(root, "CommandLineTools"), filepath.Join(root, "Xcode.app/Contents/Developer")
	probe := ToolProbe{developer: func() string { return xcodeDeveloper(commandLine, xcode) }}
	tools := ToolCheck{Names: []string{"xcodebuild", "xcrun"}}
	job := map[string]string{}
	probe.Activate(job, tools.Names)
	found := probe.Versions(t.Context(), tools)
	if _, ok := found["xcodebuild"]; ok || found["xcrun"] == "" || len(job) != 0 {
		t.Fatalf("without Xcode: found %v, job %v", found, job)
	}
	for _, dir := range []string{commandLine, filepath.Join(xcode, "usr/bin")} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	version := func(number string) string {
		t.Helper()
		for file, data := range map[string]string{"usr/bin/xcodebuild": "tool", "../version.plist": number} {
			if err := os.WriteFile(filepath.Join(xcode, file), []byte(data), 0755); err != nil {
				t.Fatal(err)
			}
		}
		return probe.Versions(t.Context(), tools)["xcodebuild"]
	}
	first, second := version("27.3"), version("27.10")
	if first == "" || second == "" || first == second {
		t.Fatalf("Xcode update: %q -> %q", first, second)
	}
	probe.Activate(job, tools.Names)
	if job["DEVELOPER_DIR"] != xcode || probe.PathConflict("/usr/bin", tools.Names) != "" {
		t.Fatalf("job doesn't use the Xcode found: %v", job)
	}
	job["DEVELOPER_DIR"] = "/chosen"
	if probe.Activate(job, tools.Names); job["DEVELOPER_DIR"] != "/chosen" {
		t.Fatal("replaced the job's own choice")
	}
}

// A worker under launchd or systemd has no uv on PATH: the build fetches
// the pinned release once, refuses a wrong digest, and reuses the copy.
func TestPinnedToolWhenPathLacksIt(t *testing.T) {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	script := []byte("#!/bin/sh\necho uv 0.8.22\n")
	tw.WriteHeader(&tar.Header{Name: "uv-dist/uv", Mode: 0o755, Size: int64(len(script)), Typeflag: tar.TypeReg})
	tw.Write(script)
	tw.Close()
	gz.Close()
	archive := buf.Bytes()
	sum := sha256.Sum256(archive)
	key := runtime.GOOS + "/" + runtime.GOARCH
	old, oldFetch := toolChecksums[key], fetchTool
	t.Cleanup(func() { toolChecksums[key], fetchTool = old, oldFetch })
	fetches := 0
	fetchTool = func(context.Context, string) (io.ReadCloser, error) {
		fetches++
		return io.NopCloser(bytes.NewReader(archive)), nil
	}
	t.Setenv("PATH", t.TempDir())
	c, _, _ := newCache(t)

	normalFetch := fetchTool
	ctx, stop := context.WithCancelCause(t.Context())
	fetchTool = func(ctx context.Context, _ string) (io.ReadCloser, error) {
		stop(errors.New("yield build"))
		return nil, context.Cause(ctx)
	}
	if _, err := c.tool(ctx, "uv", os.Getenv("PATH")); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted download became a setup failure: %v", err)
	}
	fetchTool = normalFetch

	toolChecksums[key] = [2]string{"0000000000000000000000000000000000000000000000000000000000000000", old[1]}
	if _, err := c.tool(t.Context(), "uv", os.Getenv("PATH")); err == nil {
		t.Fatal("an archive with the wrong digest was installed")
	}
	toolChecksums[key] = [2]string{hex.EncodeToString(sum[:]), old[1]}
	exe, err := c.tool(t.Context(), "uv", os.Getenv("PATH"))
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(exe); !bytes.Equal(got, script) {
		t.Fatalf("installed %q", got)
	}
	if again, err := c.tool(t.Context(), "uv", os.Getenv("PATH")); err != nil || again != exe || fetches != 2 {
		t.Fatalf("second resolve: %s %v, %d fetches", again, err, fetches)
	}
	if _, err := c.tool(t.Context(), "npm", os.Getenv("PATH")); err == nil {
		t.Fatal("npm has no pinned release and is not on PATH")
	}
	oldDigest := isolatedUVChecksums[key]
	t.Cleanup(func() { isolatedUVChecksums[key] = oldDigest })
	isolatedUVChecksums[key] = fmt.Sprintf("%x", sha256.Sum256(script))
	// A trailing slash in TMPDIR can give the gate a doubled separator.
	privateRoot := t.TempDir() + string(filepath.Separator)
	for _, scoped := range []*Cache{c.privateCache(privateRoot), c.attemptCache(t.TempDir())} {
		path, err := scoped.tool(t.Context(), "uv", os.Getenv("PATH"))
		want := filepath.Join(scoped.root, "tools", "uv-"+pinnedUVVersion, "uv")
		if err != nil || fetches != 2 || path != want {
			t.Fatalf("private tool: got %q, want %q, %v, %d fetches", path, want, err, fetches)
		}
		if err := os.WriteFile(path, []byte("changed"), 0700); err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(exe); err != nil || !bytes.Equal(got, script) {
			t.Fatalf("private write changed the worker tool: %v", err)
		}
	}
}

func TestPinnedToolFetchFollowsNewHTTPSRedirects(t *testing.T) {
	const source = "https://example.org/tool.tar.gz"
	const payload = "archive bytes"
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	for _, tc := range []struct{ name, target, finding string }{
		{name: "long chain"},
		{name: "timeout", finding: "TLS handshake timeout"},
		{name: "malformed", target: "https://example.org/%zz?sig=signed-token", finding: "invalid redirect"},
		{name: "cycle", target: source, finding: "earlier URL"},
		{name: "downgrade", target: "http://example.org/tool.tar.gz", finding: "off HTTPS"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if calls == 9 && tc.name == "timeout" {
					return nil, fmt.Errorf("TLS handshake timeout")
				}
				if strings.Contains(r.Referer(), "signed-token") {
					t.Error("forwarded a signed redirect URL")
				}
				target := tc.target
				if calls <= 8 {
					target = fmt.Sprintf("https://example.org/asset/%d?sig=signed-token", calls)
				}
				if calls <= 9 && target != "" {
					return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {target}}, Body: http.NoBody}, nil
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(payload))}, nil
			})
			body, err := fetchTool(t.Context(), source)
			if tc.finding != "" {
				if err == nil || !strings.Contains(err.Error(), tc.finding) || strings.Contains(err.Error(), "signed-token") || calls != 9 {
					t.Fatalf("redirect finding: %v, requests %d", err, calls)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer body.Close()
			got, err := io.ReadAll(body)
			if err != nil || string(got) != payload || calls != 9 {
				t.Fatalf("archive: %q, %v, requests %d", got, err, calls)
			}
		})
	}
}

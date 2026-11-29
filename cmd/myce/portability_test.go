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
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/internal/myce"
)

func TestPortabilityCLIUntargetedCPU(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	path := filepath.Join(root, "adapter.yaml")
	const data = `schema: 1
project: adapter-fixture
entries:
  work:
    source: {directory: source}
    run: {command: [sh, run.sh]}
    needs: {tools: [sh]}
    outputs: {result: results}
`
	write := func(path, data string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir("source", 0700); err != nil {
		t.Fatal(err)
	}
	write("source/run.sh", "test -z \"${MYCE_TOKEN:-}\" || exit 1\nprintf accepted > result\n")
	write(path, data)
	state := t.TempDir()
	d, err := myce.StartDev(myce.DevConfig{EnvironmentCacheLimit: 1 << 30, Address: "127.0.0.1:0", Database: filepath.Join(state, "queue.db"), Checkpoints: filepath.Join(state, "checkpoints"), FileStore: filepath.Join(state, "files"), Token: "portability-fixture", GPU: "cpu", MemoryGB: 4, Workers: 1, Interval: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithTimeout(context.Background(), devTestTimeout)
	defer cancel()
	if err := d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	authority := []string{"--queue", d.URL, "--token", "portability-fixture"}
	resolve := func() myce.ResolveReport {
		t.Helper()
		args := append([]string{"check", "--resolve", "--json", "--entry", "work"}, authority...)
		var out bytes.Buffer
		var report myce.ResolveReport
		if err := specCommand(append(args, path), &out, io.Discard); err != nil || json.Unmarshal(out.Bytes(), &report) != nil {
			t.Fatalf("resolve: %v\n%s", err, &out)
		}
		return report
	}
	resolved := resolve()
	if len(resolved.Targets) != 1 || resolved.Targets[0].Target.Platform != "cpu" || !resolved.Targets[0].Eligible {
		t.Fatalf("omitted platform did not resolve to CPU: %+v", resolved.Targets)
	}
	var out, diagnostics bytes.Buffer
	args := append([]string{"--adapter", path, "--entry", "work", "--out", filepath.Join(state, "accepted")}, authority...)
	if err := runCommand(ctx, args, &out, &diagnostics); err != nil {
		t.Fatalf("run with omitted platform: %v\n%s\n%s", err, &out, &diagnostics)
	}
	if result, err := os.ReadFile(filepath.Join(state, "accepted", "result")); err != nil || string(result) != "accepted" {
		t.Fatalf("accepted result: %q %v", result, err)
	}

	write(path, data+"    environment: {lock_file: uv.lock, python: '3.12'}\n")
	write("pyproject.toml", `[project]
name = "portable-fixture"
version = "0.1.0"
requires-python = ">=3.12"
[tool.uv]
environments = [
    "sys_platform == 'darwin' and platform_machine == 'arm64'",
    "sys_platform == 'linux' and platform_machine == 'x86_64'",
    "sys_platform == 'linux' and platform_machine == 'aarch64'",
]
`)
	write("uv.lock", `version = 1
revision = 3
requires-python = ">=3.12"
resolution-markers = [
    "platform_machine == 'arm64' and sys_platform == 'darwin'",
    "platform_machine == 'x86_64' and sys_platform == 'linux'",
    "platform_machine == 'aarch64' and sys_platform == 'linux'",
]
supported-markers = [
    "platform_machine == 'arm64' and sys_platform == 'darwin'",
    "platform_machine == 'x86_64' and sys_platform == 'linux'",
    "platform_machine == 'aarch64' and sys_platform == 'linux'",
]

[[package]]
name = "portable-fixture"
version = "0.1.0"
source = { virtual = "." }
`)
	snapshot, err := status(ctx, d.Client())
	if err != nil || len(snapshot.Machines) != 1 {
		t.Fatalf("dev worker: %v %+v", err, snapshot.Machines)
	}
	targets := []myce.ExecutionTarget{
		{OS: "darwin", Arch: "arm64", Platform: "cpu"},
		{OS: "linux", Arch: "amd64", Platform: "cpu"},
		{OS: "linux", Arch: "arm64", Platform: "cpu"},
	}
	// Synthetic CPU inventories exercise all architectures without executing
	// a payload outside the one real laptop worker.
	for _, target := range targets {
		m := *snapshot.Machines[0]
		m.ID = "fixture-" + target.OS + "-" + target.Arch
		m.HostID, m.Session = "host-"+m.ID, "session-"+m.ID
		profile := *m.CapabilityProfile
		profile.OS, profile.Arch = target.OS, target.Arch
		m.CapabilityProfile = &profile
		m.EnvironmentBuilder = true
		m.ToolInventory = map[string][]string{"": {"sh"}}
		body, err := json.Marshal(myce.Checkin{Machine: m, AttemptProtocol: "keyed-attempt-v1"})
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, "POST", d.URL+"/api/workers/checkin", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer portability-fixture")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Myce-Start-Gate", "host-launch-v3")
		req.Header.Set("X-Myce-Checkin-Period", "30s")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		reply, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("fake %v check-in: %s %s %v", target, resp.Status, reply, err)
		}
	}
	args = append([]string{"--adapter", path, "--entry", "work"}, authority...)
	out.Reset()
	if err := portabilityCommand(ctx, args, &out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "declared=false") || strings.Contains(out.String(), "Requirement backend:cpu") || strings.Contains(out.String(), "admission=blocked: environment") {
		t.Fatalf("misleading portability report:\n%s", &out)
	}
	out.Reset()
	if err := portabilityCommand(ctx, append(args, "--json"), &out); err != nil {
		t.Fatal(err)
	}
	var report myce.PortabilityReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	resolved = resolve()
	for _, target := range targets {
		index := slices.IndexFunc(report.Targets, func(row myce.PortabilityTarget) bool { return row.Target == target })
		if index < 0 {
			t.Fatalf("missing portability row for %+v", target)
		}
		row := report.Targets[index]
		if !row.Declared || row.AuthoredEligibility != "unrestricted targets" || !strings.HasPrefix(row.EnvironmentCoverage, "declared:") ||
			!slices.ContainsFunc(row.Hosts, func(host myce.PortabilityHost) bool {
				return host.Admission == "can admit after environment preparation"
			}) {
			t.Errorf("unexpected portability row: %+v", row)
		}
		if !slices.ContainsFunc(resolved.Targets, func(row myce.ResolveTarget) bool { return row.Target == target && row.Eligible }) {
			t.Errorf("resolve did not find eligible worker for %+v: %+v", target, resolved.Targets)
		}
	}
}

func TestPortabilityCLIAdapterReadOnly(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "adapter.yaml")
	data := strings.Replace(cpuAdapterYAML(root), "    source:", "    requirement_reasons: {backend:cpu: 'authored reason /private/project'}\n    source:", 1)
	data = strings.Replace(data, "    source:", "    allowed_machines: [private-host]\n    source:", 1)
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "POST" || r.URL.Path != "/api/portability" {
			t.Errorf("unexpected action %s %s", r.Method, r.URL.Path)
		}
		var request myce.PortabilityRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		if request.Spec == nil || request.Spec.Needs.CPUCores != 1 || request.Recipe != nil || request.RequirementReasons["backend:cpu"] == "" {
			t.Errorf("metadata: %+v", request)
		}
		json.NewEncoder(w).Encode(myce.PortabilityReport{Inventory: "unknown", Targets: []myce.PortabilityTarget{}, Requirements: []myce.PortabilityRequirement{}, Notes: []string{"read-only"}})
	}))
	defer server.Close()
	for _, format := range []string{"text", "json"} {
		args := []string{"--adapter", file, "--entry", "work", "--queue", server.URL, "--token", "fixture-token"}
		if format == "json" {
			args = append(args, "--json")
		}
		var out bytes.Buffer
		if err := portabilityCommand(context.Background(), args, &out); err != nil {
			t.Fatal(err)
		}
		if format == "text" && !strings.Contains(out.String(), "Inventory: unknown") {
			t.Fatal(out.String())
		}
		if format == "json" && !json.Valid(out.Bytes()) {
			t.Fatal(out.String())
		}
		if !strings.Contains(out.String(), "omit allowed_machines") || strings.Contains(out.String(), "private-host") {
			t.Fatal("missing/private placement advice", out.String())
		}
	}
	if calls != 2 {
		t.Fatal(calls)
	}
	if _, err := os.Stat(filepath.Join(root, ".mycelium")); !os.IsNotExist(err) {
		t.Fatal("advice created run state")
	}
}

func TestPortabilityCLIInventoryAndExtension(t *testing.T) {
	for _, extension := range []string{"", "example@1"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req myce.PortabilityRequest
			json.NewDecoder(r.Body).Decode(&req)
			if req.Extension != extension || req.Spec != nil || req.Recipe != nil {
				t.Errorf("request: %+v", req)
			}
			json.NewEncoder(w).Encode(myce.PortabilityReport{Inventory: "unknown"})
		}))
		args := []string{"--queue", server.URL, "--token", "fixture"}
		if extension != "" {
			args = append(args, "--extension", extension)
		}
		var out bytes.Buffer
		err := portabilityCommand(context.Background(), args, &out)
		server.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestPortabilityCLINativeMetadataDoesNotExecute(t *testing.T) {
	root := t.TempDir()
	for name, value := range map[string]string{"uv.lock": "version = 1\n", "pyproject.toml": "[project]\nname = 'fixture'\n", "build.sh": "touch must-not-run\n"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	data := portabilityNativeAdapterYAML(root)
	file := filepath.Join(root, "adapter.yaml")
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/portability" {
			t.Errorf("unexpected mutation %s", r.URL.Path)
		}
		var req myce.PortabilityRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		if req.Recipe == nil || len(req.Recipe.Variants) != 1 || len(req.Recipe.Files["uv.lock"]) == 0 || len(req.Recipe.Files["pyproject.toml"]) == 0 || len(req.Recipe.Files["build.sh"]) == 0 || req.Recipe.Digest != "" {
			t.Errorf("missing native metadata: %+v", req)
		}
		json.NewEncoder(w).Encode(myce.PortabilityReport{Inventory: "unknown"})
	}))
	defer server.Close()
	var out bytes.Buffer
	if err := portabilityCommand(context.Background(), []string{"--adapter", file, "--queue", server.URL, "--token", "fixture"}, &out); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "must-not-run")); !os.IsNotExist(err) {
		t.Fatal("advice executed payload")
	}
}

func portabilityNativeAdapterYAML(root string) string {
	return `schema: 1
project: native-portability
default: work
entries:
  work:
    source: {directory: "` + root + `"}
    variants:
      - target: {os: linux, arch: arm64, platform: cuda}
        needs: {memory_gb: 1}
        execution:
          main: {command: [sh, '{extension}/build.sh'], environment: main}
        environments:
          main: {backend: uv, python: '3.12', lock_file: uv.lock, build: [sh, '{extension}/build.sh']}
        checks: {qualification: [sh, '{extension}/build.sh']}
        baselines:
          extension:work: {input: input, output: native, measure: exact, native: fixture, variation: exact}
`
}

func TestPortabilityCLIRealAPILargeLock(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "uv.lock"), bytes.Repeat([]byte("#"), 800<<10), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "pyproject.toml"), []byte("[project]\nname='fixture'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "build.sh"), []byte("exit 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "adapter.yaml")
	if err := os.WriteFile(file, []byte(portabilityNativeAdapterYAML(root)), 0600); err != nil {
		t.Fatal(err)
	}
	q, err := myce.Open(filepath.Join(t.TempDir(), "queue.db"), t.TempDir(), myce.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	server := httptest.NewServer(myce.API{Queue: q, Token: "local-test-token"}.Handler())
	defer server.Close()
	var out bytes.Buffer
	if err := portabilityCommand(context.Background(), []string{"--adapter", file, "--queue", server.URL, "--token", "local-test-token", "--json"}, &out); err != nil {
		t.Fatal(err)
	}
	var report myce.PortabilityReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Targets) != 1 || len(report.Targets[0].Environments) != 1 || report.Targets[0].Environments[0].Inputs != "present" {
		t.Fatalf("large lock lost from advice: %+v", report)
	}
	out.Reset()
	err = specCommand([]string{"check", "--resolve", "--json", "--queue", server.URL, "--token", "local-test-token", file}, &out, io.Discard)
	// No worker is registered: the authored native recipe remains unknown,
	// while the valid large lock must survive the same base64 transport.
	if exitCode(err) != 1 {
		t.Fatalf("unqualified native resolve: %v", err)
	}
	var resolved myce.ResolveReport
	if err := json.Unmarshal(out.Bytes(), &resolved); err != nil {
		t.Fatal(err)
	}
	if resolved.Portability == nil || len(resolved.Portability.Targets) != 1 || len(resolved.Portability.Targets[0].Environments) != 1 || resolved.Portability.Targets[0].Environments[0].Inputs != "present" {
		t.Fatalf("large lock lost from resolve: %+v", resolved)
	}

}

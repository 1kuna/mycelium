package main

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
	"mycelium/v7/worker"
)

func TestWindowsPlainCommands(t *testing.T) {
	c, _ := startWindowsTrial(t, nil)
	tests := []struct {
		name    string
		command []string
		files   map[string]string
		passed  string
	}{
		{"go-test", []string{"go", "test", "-v", "./..."}, map[string]string{
			"go.mod":         "module windowsqualify\n\ngo 1.25\n",
			"verify_test.go": "package qualify\nimport \"testing\"\nfunc TestToolchain(t *testing.T) { t.Log(\"Go test ran\") }\n",
		}, "Go test ran"},
		{"dotnet-test", []string{"dotnet", "test", "--nologo"}, map[string]string{
			"Verify.csproj": `<Project Sdk="Microsoft.NET.Sdk">
<PropertyGroup><TargetFramework>net8.0</TargetFramework><IsTestProject>true</IsTestProject></PropertyGroup>
<ItemGroup>
  <PackageReference Include="Microsoft.NET.Test.Sdk" Version="17.11.1" />
  <PackageReference Include="MSTest.TestFramework" Version="3.6.4" />
  <PackageReference Include="MSTest.TestAdapter" Version="3.6.4" />
</ItemGroup>
</Project>`,
			"Verify.cs": `using Microsoft.VisualStudio.TestTools.UnitTesting;
[TestClass] public class Verify { [TestMethod] public void Child() { Assert.AreEqual(4, 2 + 2); } }`,
		}, "Passed:"},
		{"npm-test", []string{"cmd.exe", "/d", "/c", "npm", "test"}, map[string]string{
			"package.json":    `{"name":"windows-qualification","scripts":{"test":"node --test verify.test.cjs"}}`,
			"verify.test.cjs": `require("node:test")("npm test ran", () => require("node:assert").equal(2 + 2, 4));`,
		}, "npm test ran"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			s := windowsTrialSpec(tt.name, "windows", "cpu", tt.command...)
			s.Needs.HostMemoryGB = 1
			s.Needs.Network = true // dotnet restores its test SDK and adapter
			s.Run.Env = map[string]string{"DOTNET_NOLOGO": "1", "DOTNET_CLI_TELEMETRY_OPTOUT": "1",
				"DOTNET_GENERATE_ASPNET_CERTIFICATE": "false", "DOTNET_SKIP_FIRST_TIME_EXPERIENCE": "1"}
			s.Files, s.Inputs = contract.FileManifest{}, map[string]string{}
			dir := t.TempDir()
			for name, content := range tt.files {
				path := filepath.Join(dir, name)
				if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
					t.Fatal(err)
				}
				ref, err := c.PutPath(ctx, path)
				if err != nil {
					t.Fatal(err)
				}
				s.Files[name], s.Inputs[name] = ref, name
			}
			j, err := c.Submit(ctx, s, "")
			if err != nil {
				t.Fatal(err)
			}
			j, err = waitWindowsJob(ctx, c, j.ID, func(j contract.Job) bool { return j.State.Terminal() })
			if err != nil {
				t.Fatalf("wait for %s (%s): %v", tt.name, j.Reason, err)
			}
			logs, err := c.Logs(ctx, j.ID, 0)
			if err != nil {
				t.Fatal(err)
			}
			var output strings.Builder
			for _, line := range logs {
				output.WriteString(line.Text)
			}
			if j.State != contract.StateSucceeded || !strings.Contains(output.String(), tt.passed) {
				t.Fatalf("job %s (%s): %s", j.State, j.Reason, output.String())
			}
			t.Log(output.String())
		})
	}
}

func TestWindowsSwitchOffWithWork(t *testing.T) {
	eof, tray := io.Pipe()
	defer eof.Close()
	defer tray.Close()
	c, trial := startWindowsTrial(t, eof)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	s := windowsTrialSpec("active-at-off", "windows", "cpu", "ping.exe", "-n", "90", "127.0.0.1")
	j, err := c.Submit(ctx, s, "")
	if err != nil {
		t.Fatal(err)
	}
	j, err = waitWindowsJob(ctx, c, j.ID, func(j contract.Job) bool { return j.StartedAt != nil || j.State.Terminal() })
	if err != nil || j.StartedAt == nil || j.State.Terminal() {
		t.Fatalf("job did not start: %s (%s) %v", j.State, j.Reason, err)
	}
	if err := tray.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-trial.exited:
		if trial.err != nil {
			t.Fatal(trial.err)
		}
	case <-ctx.Done():
		t.Fatal("worker did not finish the Off path while its job was active")
	}
	if err := worker.CheckStorageIdle(trial.root); err != nil {
		t.Fatal(err)
	}
	j, err = c.Job(ctx, j.ID, "")
	if err != nil || !j.ReleaseConfirmed || j.State == contract.StateRunning || j.State == contract.StateSucceeded {
		t.Fatalf("Off did not confirm release of active work: %s (release: %v) %v", j.State, j.ReleaseConfirmed, err)
	}
}

type windowsTrialWorker struct {
	root   string
	exited chan struct{}
	err    error
}

func startWindowsTrial(t *testing.T, tray io.Reader) (*client.Client, *windowsTrialWorker) {
	t.Helper()
	root := t.TempDir()
	node := windowsTrialNode(root)
	c, cfg, closeTrial, err := windowsTrial(root, node, runtime.New(runtime.Config{}), probe.Local(node))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTrial)
	run, cancel := context.WithCancel(t.Context())
	bound := make(chan struct{})
	cfg.Bound = func() { close(bound) }
	if tray != nil {
		go watchWindowsSwitch(run, cfg, bound, tray, io.Discard)
	}
	w := &windowsTrialWorker{root: node.StateRoot, exited: make(chan struct{})}
	go func() {
		w.err = dev.RunWorker(run, cfg)
		close(w.exited)
	}()
	t.Cleanup(func() {
		cancel()
		<-w.exited
	})
	select {
	case <-bound:
	case <-w.exited:
		t.Fatalf("worker exited before binding: %v", w.err)
	case <-time.After(20 * time.Second):
		t.Fatal("worker did not bind to the qualification queue")
	}
	return c, w
}

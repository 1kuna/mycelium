package main

import (
	"bytes"
	"context"
	"fmt"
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

func TestWindowsServiceOnlyRequiresSupportedServiceManager(t *testing.T) {
	for _, args := range [][]string{
		{"install", "worker", "--service-only"},
		{"install", "worker", "--service-only", "--dry-run"},
	} {
		var out, errOut bytes.Buffer
		code := run(args, strings.NewReader(""), &out, &errOut)
		if code != 1 || out.Len() != 0 || !strings.Contains(errOut.String(), "only Linux systemd user units and macOS launchd are supported") {
			t.Fatalf("%v exit %d, stdout %q, stderr %q", args, code, &out, &errOut)
		}
	}
}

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
			stageWindowsTrialFiles(t, ctx, c, &s, tt.files)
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
	// The Windows hosted lane has taken over a minute to assign and run
	// a small cold toolchain job. Bound startup independently of Off.
	startup, cancelStartup := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancelStartup()
	s := windowsTrialSpec("active-at-off", "windows", "cpu", "powershell.exe", "-NoProfile", "-NonInteractive",
		"-ExecutionPolicy", "Bypass", "-File", "checkpoint.ps1")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	stageWindowsTrialFiles(t, startup, c, &s, map[string]string{"checkpoint.ps1": windowsOffCheckpoint})
	j, err := c.Submit(startup, s, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("submitted checkpoint fixture %s at %s", j.ID, time.Now().Format(time.RFC3339Nano))
	// A withdrawn, unsent grant consumes an attempt number without ever
	// creating a work directory. Check the command that actually started.
	j, err = waitWindowsJob(startup, c, j.ID, func(g contract.Job) bool {
		return g.StartedAt != nil || g.State.Terminal()
	})
	if err != nil || j.Starts != 1 || j.State.Terminal() {
		t.Fatalf("expected one active command before Off: %s, attempt %d, starts %d, error %v", j.State, j.Attempt, j.Starts, err)
	}
	// A start report alone cannot prove PowerShell reached its checkpoint loop.
	attempt := filepath.Join(trial.root, "attempts", fmt.Sprintf("%s-%d", j.ID, j.Attempt))
	ready := filepath.Join(attempt, "work", "checkpoint-ready")
	ticks := time.NewTicker(50 * time.Millisecond)
	defer ticks.Stop()
	for {
		if _, err := os.Stat(ready); err == nil {
			t.Logf("checkpoint loop ready at %s", time.Now().Format(time.RFC3339Nano))
			break
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		select {
		case <-ticks.C:
		case <-startup.Done():
			diagnose, stop := context.WithTimeout(t.Context(), 5*time.Second)
			state, stateErr := c.Job(diagnose, j.ID, "")
			logs, logErr := c.Logs(diagnose, j.ID, 0)
			stop()
			for _, line := range logs {
				t.Log(line.Text)
			}
			for _, name := range []string{"work", filepath.Join("work", "checkpoint.ps1"), "tmp", "checkpoint"} {
				_, statErr := os.Stat(filepath.Join(attempt, name))
				t.Logf("attempt %s exists: %v (%v)", name, statErr == nil, statErr)
			}
			t.Fatalf("the checkpoint loop did not start: %s (%s), attempt %d, worker reported start %v, queue error %v, log error %v",
				state.State, state.Reason, state.Attempt, state.StartedAt != nil, stateErr, logErr)
		}
	}
	cancelStartup()
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	if err := tray.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-trial.exited:
		if trial.err != nil {
			t.Fatal(trial.err)
		}
	case <-ctx.Done():
		diagnose, stop := context.WithTimeout(t.Context(), 5*time.Second)
		defer stop()
		state, stateErr := c.Job(diagnose, j.ID, "")
		logs, logErr := c.Logs(diagnose, j.ID, 0)
		for _, line := range logs {
			t.Log(line.Text)
		}
		for _, name := range []string{filepath.Join("tmp", ".myce-stop"), filepath.Join("checkpoint", "generation.json")} {
			_, statErr := os.Stat(filepath.Join(attempt, name))
			t.Logf("%s exists: %v (%v)", name, statErr == nil, statErr)
		}
		t.Fatalf("worker did not finish Off: job %s (%s), state error %v, log error %v", state.State, state.Reason, stateErr, logErr)
	}
	if err := worker.CheckStorageIdle(trial.root); err != nil {
		t.Fatal(err)
	}
	jobID := j.ID
	j, err = c.Job(ctx, jobID, "")
	if err != nil || !j.ReleaseConfirmed || j.State != contract.StateQueued || j.Progress != 1 {
		diagnose, stop := context.WithTimeout(t.Context(), 5*time.Second)
		defer stop()
		logs, logErr := c.Logs(diagnose, jobID, 0)
		for _, line := range logs {
			t.Log(line.Text)
		}
		t.Fatalf("Off did not confirm release and requeue from the saved checkpoint: %s (release: %v, progress: %d), job error %v, log error %v",
			j.State, j.ReleaseConfirmed, j.Progress, err, logErr)
	}
}

const windowsOffCheckpoint = `
$ErrorActionPreference = 'Stop'
[IO.File]::WriteAllText((Join-Path $PWD 'checkpoint-ready'), 'ready')
while (!(Test-Path -LiteralPath $env:MYCE_CHECKPOINT_REQUEST_FILE)) {
    Start-Sleep -Milliseconds 50
}
Write-Output 'checkpoint request observed'
# Model reaching a safe point after the old three-period inactivity window.
Start-Sleep -Seconds 6
$generation = Join-Path $env:MYCE_CHECKPOINT_DIR 'generation-1'
New-Item -ItemType Directory -Path $generation | Out-Null
$file = Join-Path $generation 'state.txt'
[IO.File]::WriteAllText($file, "saved on Off")
$sha = (Get-FileHash -LiteralPath $file -Algorithm SHA256).Hash.ToLowerInvariant()
$bytes = (Get-Item -LiteralPath $file).Length
$marker = @{
    protocol = 'checkpoint-local-files-v1'
    myce_checkpoint = @{
        generation = 1
        files = @{ 'generation-1/state.txt' = @{ sha256 = $sha; size_bytes = $bytes } }
    }
} | ConvertTo-Json -Depth 5 -Compress
$temp = Join-Path $env:MYCE_CHECKPOINT_DIR 'generation.tmp'
[IO.File]::WriteAllText($temp, $marker)
[IO.File]::Move($temp, (Join-Path $env:MYCE_CHECKPOINT_DIR 'generation.json'))
Write-Output 'checkpoint generation published'
`

func stageWindowsTrialFiles(t *testing.T, ctx context.Context, c *client.Client, s *contract.Spec, files map[string]string) {
	t.Helper()
	s.Files, s.Inputs = contract.FileManifest{}, map[string]contract.Input{}
	dir := t.TempDir()
	for name, content := range files {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		ref, err := c.PutPath(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		s.Files[name], s.Inputs[name] = ref, contract.Input{Path: name}
	}
}

type windowsTrialWorker struct {
	root   string
	exited chan struct{}
	err    error
}

type windowsTrialClient struct {
	*client.Client
	t    *testing.T
	last string
}

func (c *windowsTrialClient) Checkin(ctx context.Context, in contract.Checkin) (contract.CheckinReply, error) {
	reply, err := c.Client.Checkin(ctx, in)
	var trace strings.Builder
	fmt.Fprintf(&trace, "ledger complete=%t, memory stale=%t, pools=%d, period=%s, error=%v",
		in.LedgerComplete, in.Sample.MemoryStale, len(in.Sample.Pools), reply.Period, err)
	for _, d := range reply.Directives {
		fmt.Fprintf(&trace, ", directive %s/%d=%s", d.Ref.Job, d.Ref.Attempt, d.Action)
		if d.Action == contract.ActStop {
			fmt.Fprintf(&trace, " save=%t grace=%s", d.Save, d.Grace)
		}
	}
	for _, a := range in.Attempts {
		fmt.Fprintf(&trace, ", attempt %s/%d=%s started=%t", a.Ref.Job, a.Ref.Attempt, a.Phase, a.Started)
		if a.Phase == contract.PhaseSaving {
			fmt.Fprintf(&trace, " generation=%d written=%d hashed=%d",
				a.SaveProgress.Generation, a.SaveProgress.Written, a.SaveProgress.Hashed)
		}
		if a.Cause != nil {
			fmt.Fprintf(&trace, " cause=%s", a.Cause.Code)
		}
	}
	if line := trace.String(); line != c.last {
		c.t.Logf("worker check-in at %s: %s", time.Now().Format(time.RFC3339Nano), line)
		c.last = line
	}
	return reply, err
}

func startWindowsTrial(t *testing.T, tray io.Reader) (*client.Client, *windowsTrialWorker) {
	t.Helper()
	var root string
	if drive := os.Getenv("MYCE_TEST_SECOND_VOLUME"); drive != "" {
		var err error
		root, err = os.MkdirTemp(drive, "myce-commands-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(root) })
	} else {
		root = t.TempDir()
	}
	launcher := os.Getenv("MYCE_TEST_BOOTSTRAP")
	if launcher == "" {
		t.Skip("install a test Windows runner and set MYCE_TEST_BOOTSTRAP to its installed myce.exe")
	}
	node := windowsTrialNode(root)
	c, cfg, closeTrial, err := windowsTrial(root, node,
		runtime.New(runtime.Config{StateRoot: node.StateRoot, Launcher: launcher}), probe.Local(node))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTrial)
	run, cancel := context.WithCancel(t.Context())
	bound := make(chan struct{})
	cfg.Bound = func() { close(bound) }
	if tray != nil {
		cfg.API = &windowsTrialClient{Client: c, t: t}
		cfg.Off = windowsSwitch(tray)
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

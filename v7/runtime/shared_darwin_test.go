package runtime_test

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/files"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
)

// The test binary is also each member of a cold extension launch.
// getpriority(PRIO_DARWIN_PROCESS) reports 1 in the background band.
func TestSharedHostQoS(t *testing.T) {
	if len(os.Args) > 2 && os.Args[len(os.Args)-2] == "--" {
		role := os.Args[len(os.Args)-1]
		if bg, err := unix.Getpriority(4, 0); err != nil || bg != 1 {
			t.Fatalf("%s background=%d: %v", role, bg, err)
		}
		switch role {
		case "check":
			if err := os.WriteFile(os.Getenv(contract.EnvCheckOutput), []byte("ok"), 0600); err != nil {
				t.Fatal(err)
			}
		case "sidecar":
			ln, err := net.Listen("tcp", "127.0.0.1:"+os.Getenv("MYCE_SIDECAR_PORT"))
			if err != nil {
				t.Fatal(err)
			}
			t.Fatal(http.Serve(ln, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })))
		}
		return
	}
	if bg, err := unix.Getpriority(4, 0); err != nil {
		t.Fatal(err)
	} else {
		t.Logf("parent background=%d", bg)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := func(role string) []string { return []string{self, "-test.run=^TestSharedHostQoS$", "--", role} }
	target := contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}
	port := 0
	ext := &contract.Extension{Name: "fixture", Digest: strings.Repeat("a", 64), Files: map[string][]byte{"out": []byte("ok")}, Variants: []contract.ExtensionVariant{{
		Target: target, Setup: command("setup"), Check: command("check"),
		Execution: contract.ExecutionSpec{Main: contract.ExecutionMember{Command: command("main")},
			Sidecars: []contract.Sidecar{{Name: "web", Command: command("sidecar"), Port: &port, Readiness: &contract.Readiness{Timeout: "10s"}}}},
		Baselines: map[string]contract.ExtensionBaseline{"extension:fixture": {Input: "in", Output: "out", Measure: "exact"}},
	}}}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	api := &qosQueue{cancel: cancel, t: t, launch: contract.Launch{
		Ref: contract.AttemptRef{Job: "job-1", Attempt: 1}, Project: "example", Class: "test", Cores: 1,
		InteractiveReserveGB: 2, Expected: map[string]uint64{"ram": 1 << 30}, Extension: ext, Check: true,
		Variant: contract.Variant{Target: target, Isolation: "sandboxed", Environment: &contract.EnvironmentRecipe{Build: command("build")}},
	}}
	root := t.TempDir()
	err = dev.RunWorker(ctx, dev.WorkerConfig{
		Node: contract.NodeConfig{Host: "fixture", StateRoot: filepath.Join(root, "state"), CacheRoot: filepath.Join(root, "cache")},
		API:  api, Runner: runtime.FixtureRunner(t), Transfer: files.NewTransfer("", "", nil),
		Prober: probe.Fake(4, 8, nil), Clock: contract.SystemClock{},
	})
	if err != nil || !api.success {
		t.Fatalf("shared extension failed: %v (%v)", err, ctx.Err())
	}
}

type qosQueue struct {
	contract.WorkerAPI
	t             *testing.T
	cancel        context.CancelFunc
	launch        contract.Launch
	sent, success bool
}

func (q *qosQueue) Checkin(_ context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	r := contract.CheckinReply{Period: time.Second}
	if !q.sent && len(c.Sample.Pools) > 0 {
		r.Directives = []contract.Directive{{Ref: q.launch.Ref, Action: contract.ActStart, Launch: &q.launch}}
		q.sent = true
	}
	for _, a := range c.Attempts {
		if a.Phase == contract.PhaseRefused {
			q.t.Errorf("refused: %+v", a.Cause)
			q.cancel()
		}
	}
	return r, nil
}

func (q *qosQueue) AppendLogs(_ context.Context, b contract.LogBatch) error {
	for _, c := range b.Chunks {
		q.t.Log(c.Text)
	}
	return nil
}

func (q *qosQueue) Complete(_ context.Context, r contract.AttemptResult) error {
	q.success = r.Success
	q.t.Logf("extension result: %s, cause %+v", r.Outcome, r.Cause)
	q.cancel()
	return nil
}

// A worker with no running attempts sends a sleep notice when it stops.
func (q *qosQueue) Sleep(context.Context, contract.SleepNotice) error { return nil }

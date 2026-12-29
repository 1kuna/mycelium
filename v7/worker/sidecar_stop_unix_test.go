//go:build darwin || linux

package worker

import (
	"os"
	"path/filepath"
	goruntime "runtime"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

func TestSidecarStopPreservesCheckpointAllowance(t *testing.T) {
	for _, tc := range []struct {
		name            string
		requested, save bool
	}{
		{name: "helper exits during requested save", requested: true, save: true},
		{name: "failed helper triggers save", save: true},
		{name: "main ignores stop after helper failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := makeHarness(t)
			cfg := h.config()
			cfg.Runner = runtime.New(runtime.Config{})
			cfg.Clock = contract.SystemClock{}
			h.bootWith(cfg)
			t.Cleanup(func() {
				h.w.mu.Lock()
				a := h.w.attempts[ref1]
				var p contract.Process
				if a != nil {
					p = a.proc
				}
				h.w.mu.Unlock()
				if p != nil {
					_ = p.Kill()
				}
			})

			dir := t.TempDir()
			mark := func(name string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(dir, name), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			has := func(name string) bool {
				_, err := os.Stat(filepath.Join(dir, name))
				return err == nil
			}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.Variant.Target.OS, l.Variant.Target.Arch = goruntime.GOOS, goruntime.GOARCH
				l.Variant.Sidecars = true
				l.Resumable = tc.save
				l.CheckpointGrace = 12 * time.Second
				trap := `trap 'touch "$0/term"' TERM`
				if tc.save {
					trap = `trap 'touch "$0/term"; sleep 7; touch "$0/saved"; exit 0' TERM`
				}
				l.Command = []string{"/bin/sh", "-c", trap + `; touch "$0/ready"; while :; do sleep .05; done`, dir}
				code := "1"
				if tc.requested {
					code = "0"
				}
				l.Sidecars = []contract.Sidecar{{Name: "helper", Command: []string{"/bin/sh", "-c",
					`while [ ! -f "$0/fail" ]; do sleep .05; done; exit "$1"`, dir, code}}}
			})}})
			h.cycle()
			h.wait(func() bool { return has("ready") }, false, func() {})
			if tc.requested {
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{{
					Ref: ref1, Action: contract.ActStop, Save: true, Cause: contract.StopPause,
				}}})
				h.cycle()
				h.wait(func() bool { return has("term") }, false, func() {})
			}
			mark("fail")

			deadline := time.Now().Add(16 * time.Second)
			for {
				if r, ok := h.api.result(); ok {
					if tc.save && !has("saved") {
						t.Fatalf("sidecar cut the checkpoint short: %+v, cause %+v", r, r.Cause)
					}
					if tc.requested {
						if r.Outcome != contract.OutcomePlanned || r.StopKind != contract.StopPause {
							t.Fatalf("sidecar replaced the requested stop: %+v", r)
						}
					} else if r.Outcome != contract.OutcomeJobFault || r.Cause == nil || r.Cause.Code != "sidecar_failed" || r.Cause.Reason != "sidecar helper exited before the command" {
						t.Fatalf("sidecar failure lost: %+v, cause %+v", r, r.Cause)
					}
					if !has("term") {
						t.Fatal("main never got its cooperative stop")
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("sidecar failure left the attempt running")
				}
				time.Sleep(25 * time.Millisecond)
			}
		})
	}
}

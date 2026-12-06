package myce

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStartupDeviceOOMRequeuesWithoutLoss(t *testing.T) {
	for _, tc := range []struct {
		backend, diagnostic, predicate string
		group                          bool
	}{
		{"cuda", "CUDA error: out of memory\n  current device: 0, in function ggml_cuda_init at /private/driver.cu:42", cudaStartupOOM, false},
		{"xpu", "Level Zero failure: ZE_RESULT_ERROR_OUT_OF_DEVICE_MEMORY", xpuStartupOOM, true},
	} {
		t.Run(tc.backend, func(t *testing.T) {
			q, clock := fixture(t)
			w := recoveryWorker(t)
			w.Machine.GPU, w.Machine.Device = tc.backend, "0"
			w.Machine.CapabilityProfile.Accelerators[0].Type = tc.backend
			w.Clock = clock
			command := []string{"sh", "-c", `printf '%s\n' "$1" >&2; exit 1`, "worker", tc.diagnostic}
			s := spec("experiment")
			s.Needs.Platform = Platform{Required: []string{tc.backend}}
			s.Run.Command = command
			if tc.group {
				port := 0
				s.Run.Command = []string{"true"}
				s.Run.Sidecars = []NativeSidecar{{Name: "device", Command: command, Port: &port, Readiness: &NativeReadiness{Path: "/ready", Timeout: "5s"}}}
			}
			j := submit(t, q, s)
			a := assignedJob(machineCheck(t, q, w.Machine))
			if a == nil || a.ID != j.ID {
				t.Fatal("missing device assignment")
			}
			if err := q.Started(result(a, false)); err != nil {
				t.Fatal(err)
			}
			store, err := w.openStore()
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			store.state.Session = w.Machine.Session
			a.Checkpoint = filepath.Join(t.TempDir(), "job")
			if tc.backend == "cuda" {
				card := fakeMachineDevices()[0]
				w.selectedDevice, w.DeviceBinding = &card, card.Selector
				w.InventoryProbe = func(context.Context) ([]MachineDevice, error) {
					return []MachineDevice{card}, nil
				}
			}
			w = workerWithPreparedCheckpoint(t, w, store, *a)
			p, err := startAfterFixtureInputs(t, w, store, *a)
			if err != nil {
				t.Fatal(err)
			}
			var r Result
			select {
			case done := <-p.done:
				if done.err != nil {
					t.Fatal(done.err)
				}
				r = done.result
			case <-time.After(testWaitTimeout):
				p.deliver(w.Clock.Now(), workerStop{kill: true})
				t.Fatal("device fixture command did not exit")
			}
			if r.Success || r.OutOfMemory || !r.Interrupted || r.ExecutionCause == nil || r.ExecutionCause.Predicate != tc.predicate {
				t.Fatalf("device startup failure classified incorrectly: %+v", r)
			}
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			got, _, err := q.jobSnapshotRead(j.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.State != "queued" || got.Losses != 0 || got.InfrastructureRetries != 0 || len(got.AttemptHistory) != 1 ||
				got.AttemptHistory[0].ExecutionCause == nil || got.AttemptHistory[0].ExecutionCause.Predicate != tc.predicate ||
				got.Finding == nil || got.Finding.Owner != findingOwnerMycelium || !strings.Contains(got.Finding.What, strings.ToUpper(tc.backend)) ||
				strings.Contains(got.Finding.What, "/private/") {
				t.Fatalf("startup evidence or uncharged requeue lost: state=%s cause=%+v finding=%+v", got.State, got.ExecutionCause, got.Finding)
			}
			if cooldown := q.hostCooldown(got, &w.Machine); cooldown == nil {
				t.Fatal("failed placement was immediately eligible again")
			}
			other := w.Machine
			other.ID, other.HostID, other.Session = "other", "other-host", "other-session"
			if next := assignedJob(machineCheck(t, q, other)); next == nil || next.ID != j.ID || next.Attempt != a.Attempt+1 {
				t.Fatalf("same job did not get another placement: %+v", next)
			}
		})
	}
}

func TestStartupDeviceOOMNeedsStartupAndDriverEvidence(t *testing.T) {
	for _, tc := range []struct {
		log, backend string
		startup      bool
		want         string
	}{
		{"CUDA error: out of memory\n current device: 0, in function ggml_cuda_init at /fixture.cu", "cuda", false, cudaStartupOOM},
		{"torch.OutOfMemoryError: CUDA out of memory", "cuda", false, ""},
		{"ZE_RESULT_ERROR_OUT_OF_DEVICE_MEMORY", "xpu", false, ""},
		{"ZE_RESULT_ERROR_OUT_OF_HOST_MEMORY", "xpu", true, ""},
		{"CUDA error: out of memory", "cpu", true, ""},
		{"out of memory", "cuda", true, ""},
	} {
		if got := startupDeviceOOMPredicate(tc.log, tc.backend, tc.startup); got != tc.want {
			t.Errorf("%s startup=%t, %q: got %q want %q", tc.backend, tc.startup, tc.log, got, tc.want)
		}
	}
}

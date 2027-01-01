package runtime

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

// Work that wasn't given a card is ended with SIGKILL, so it must not be
// able to open one.
func TestOnlyXPUWorkOpensACard(t *testing.T) {
	sys := t.TempDir()
	for _, node := range []string{"card1", "renderD128", "card1-DP-1"} {
		if err := os.MkdirAll(filepath.Join(sys, "0000:03:00.0", "drm", node), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if got := driNodes(filepath.Join(sys, "*")); !slices.Equal(got, []string{"/dev/dri/card1", "/dev/dri/renderD128"}) {
		t.Fatalf("device files %v", got)
	}
	// /dev/full exercises /dev enumeration and pipe aliases in Landlock.
	// Sandboxes supply it themselves, so use a separate node outside their grants.
	const card = "/dev/full"
	other := filepath.Join(sys, "renderD129")
	if err := os.WriteFile(other, nil, 0600); err != nil {
		t.Fatal(err)
	}
	previous := xpuNodes
	xpuNodes = func() []string { return []string{card, other} }
	t.Cleanup(func() { xpuNodes = previous })
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	modes := map[string]linuxHost{}
	if m := sandboxMode(); m.enforcer == "bwrap" {
		modes["bwrap"] = linuxHost{enforcer: m.enforcer, tool: m.tool}
	}
	if landlockABI() >= 1 {
		modes["landlock"] = linuxHost{enforcer: "landlock"}
	}
	if len(modes) == 0 {
		t.Skip("needs bubblewrap or Landlock")
	}
	// Probe like a library that falls back to CPU. A failed open must
	// leave the command able to run, including through ordinary pipes.
	const probe = `
		if (exec 3<>"$CARD"); then echo opened-rw; fi
		if (exec 3<"$CARD"); then echo opened-read; fi
		if (exec 3>>"$CARD"); then echo opened-write; fi
		echo ran | cat
	`
	for name, h := range modes {
		for _, role := range []string{"plain", "sandboxed", "setup", "background", "sidecar", "assigned"} {
			t.Run(name+"/"+role, func(t *testing.T) {
				r := &Runner{}
				r.once.Do(func() { r.exe, r.host = exe, h })
				var logs logBuf
				s := spec(t, probe)
				s.Env["CARD"], s.Logs = card, &logs
				want := 0
				switch role {
				case "plain":
					s.PlainPayload = true
				case "sandboxed":
					s.Isolation, s.Env["CARD"] = "sandboxed", other
				case "setup", "background":
					s.StreamLogsOnly, s.Background = true, role == "background"
					s.Dirs.Checkpoint = ""
				case "sidecar":
					s.Sidecars = []contract.Sidecar{{Name: "probe", Command: []string{"/bin/sh", "-c", probe + "touch ready; exec sleep 60"}}}
					s.Command[2] = "while [ ! -f ready ]; do sleep 0.01; done"
				case "assigned":
					want = 3
					s.Devices = []contract.Device{{Platform: "xpu", Identity: "0000:ff:00.0"}}
				}
				exit := waitExitOf(t, start(t, r, s))
				out := logs.String()
				if exit.Code != 0 || !strings.Contains(out, "ran") || strings.Count(out, "opened-") != want {
					t.Fatalf("exit %+v, logs %q", exit, out)
				}
			})
		}
	}
}

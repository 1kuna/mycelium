package runtime

import (
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestDarwinSeatbeltDoesNotNest(t *testing.T) {
	probe := []string{sandboxExec, "-p", "(version 1)(allow default)", "/usr/bin/true"}
	cmd := exec.Command(probe[0], probe[1:]...)
	cmd.Env = []string{}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Seatbelt probe outside the runner: %v\n%s", err, out)
	}

	for _, isolation := range []string{"", "unsandboxed", "sandboxed", "ci"} {
		name := isolation
		if name == "" {
			name = "default"
		}
		t.Run(name, func(t *testing.T) {
			var logs logBuf
			s := spec(t, "")
			s.Command, s.Isolation, s.Logs = probe, isolation, &logs
			e := waitExitOf(t, start(t, New(Config{}), s), 20*time.Second)
			if e.Code != 71 || e.Cause != nil || !strings.Contains(logs.String(), "sandbox_apply: Operation not permitted") {
				t.Fatalf("expected payload's second profile to be refused, got exit %+v\n%s", e, logs.String())
			}
		})
	}
}

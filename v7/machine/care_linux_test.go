package machine

import (
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestRestartHistory(t *testing.T) {
	const boot = "reboot   system boot  kernel\n"
	const shutdown = "shutdown system down  kernel\n"
	for records, want := range map[string]string{
		"": "restart history unknown", boot + "\nwtmp begins today": "restart history unknown",
		boot + shutdown + boot: "", boot + boot: "restarted without a shutdown (crash or power loss)",
	} {
		if got := history(records); got != want {
			t.Errorf("%q: got %q", records, got)
		}
	}
}

func TestRestartDueAfterSuccessfulLaterPass(t *testing.T) {
	start := time.Now()
	pending, success, next := start.Add(time.Second), start.Add(2*time.Second), start.Add(3*time.Second)
	if restartOverdue(pending, start, success) || restartOverdue(pending, next, success) || !restartOverdue(pending, next, next.Add(time.Second)) {
		t.Fatal("need a later completed pass")
	}
}

func TestAPTPeriod(t *testing.T) {
	last := time.Date(2026, 1, 1, 23, 59, 0, 0, time.UTC)
	trigger := last.Add(time.Minute)
	for period, want := range map[string]bool{"0": false, "": false, "invalid": false, "1": true, "1d": true, "2d": false, "24h": true, "always": true} {
		if due(period, last, trigger) != want || due(period, trigger, last) {
			t.Errorf("period %q", period)
		}
	}
}

func TestLinuxPolicy(t *testing.T) {
	cmd := exec.Command("python3", "-I", "-c", `
import ast,re,sys
tree=ast.parse(sys.stdin.read())
patterns=next(ast.literal_eval(n.value) for n in tree.body if isinstance(n,ast.Assign) and n.targets[0].id=="patterns")
for pkg in "linux-firmware linux-generic-hwe-24.04 linux-image-unsigned-7 linux-headers-generic linux-modules-extra-7 nvidia-driver-580 libnvidia-compute-580 cuda-toolkit intel-opencl-icd intel-media-va-driver libze1 libze-intel-gpu1 libigc1 rocm-core amdgpu-dkms".split():
    assert any(re.match(p,pkg) for p in patterns),pkg
for pkg in "linux-libc-dev libzephyr libzeitgeist libigraph libgl1-mesa-dri libdrm-amdgpu1 libvulkan1 libglvnd0".split():
    assert not any(re.match(p,pkg) for p in patterns),pkg
`)
	cmd.Stdin = strings.NewReader(linuxCare)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
}

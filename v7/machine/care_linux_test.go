package machine

import (
	"os"
	"os/exec"
	"path/filepath"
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
for pkg in "libnvvm4 libxnvctrl0 libigfxcmrt7 libamd-comgr2 liboam1 libcg libcggl nouveau-firmware libnvblas12 libnvtoolsext1 libaccinj64-12.0 libcuinj64-12.0 i965-va-driver-shaders librocblas0 libhipblas0 libhsa-runtime64-1 linux-firmware linux-generic-hwe-24.04 linux-image-unsigned-7 linux-headers-generic linux-modules-extra-7 nvidia-driver-580 libnvidia-compute-580 cuda-toolkit intel-opencl-icd intel-media-va-driver libze1 libze-intel-gpu1 libigc1 rocm-core amdgpu-dkms amd-opencl-icd hip-runtime-amd".split():
    assert any(re.match(p,pkg) for p in patterns),pkg
for pkg in "linux-libc-dev libzephyr libzeitgeist libigraph libgl1-mesa-dri libdrm-amdgpu1 libvulkan1 libglvnd0 librocksdb8.9 librocket-dev libcgroup3 libhipercontracer1 libhipi-perl libroc0.3 linux-aws-tools-6.8.0-1008 linux-ibm-source-6.8.0 intel-gpu-tools".split():
    assert not any(re.match(p,pkg) for p in patterns),pkg
`)
	cmd.Stdin = strings.NewReader(linuxCare)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
}

func TestCareStale(t *testing.T) {
	start := time.Now()
	deadline := start.Add(4 * interval)
	if careResult("", start, time.Time{}, start) != "machine checks pending" || careResult("", start, time.Time{}, deadline) != "machine checks stopped" || careResult("current", deadline, start, deadline) != "machine checks stopped" || careResult("current", deadline, deadline, deadline) != "current" {
		t.Fatal("stale or unfinished check reported as current")
	}
}

func TestSleepMaskWithoutPolicies(t *testing.T) {
	dir := t.TempDir()
	if err := os.Symlink("/dev/null", filepath.Join(dir, "sleep.target")); err != nil {
		t.Fatal(err)
	}
	if hasSleepMask(dir) {
		t.Fatal("claimed a system mask")
	}
	if err := os.Symlink("/dev/./null", filepath.Join(dir, "hibernate.target")); err != nil {
		t.Fatal(err)
	}
	if !hasSleepMask(dir) {
		t.Fatal("lost our last mask")
	}
}

func TestHeldSecurity(t *testing.T) {
	cmd := exec.Command("python3", "-I", "-c", `
import ast,sys,re
from types import SimpleNamespace as Obj
tree=ast.parse(sys.stdin.read())
tree.body=[n for n in tree.body if (isinstance(n,ast.FunctionDef) and n.name=="held_security") or
           (isinstance(n,ast.Assign) and n.targets[0].id=="patterns")]
exec(compile(tree,"policy","exec"))
def version(n,source):
    return Obj(ver_str=n,file_list=[(Obj(archive=source),0)])
def package(name,installed,fix):
    return Obj(name=name,current_ver=version(installed,None) if installed else None,
               version_list=[version(4,"noble-updates"),version(fix,"noble-security")])
packages=[package("linux-generic",1,2),package("libhipblas0",2,3),package("librocksdb8.9",1,2),
          package("linux-headers-generic",None,2),package("linux-firmware",3,2),package("libze1",2,2)]
match=lambda name,patterns:any(re.match(p,name) for p in patterns)
def held(policy):
    return held_security(packages,policy,match,lambda a,b:a-b)
assert held(patterns)==["libhipblas0","linux-generic"]
assert held([])==[]
assert held(["^librocksdb"])==[]
assert held([p for p in patterns if match("linux-generic",[p])])==["linux-generic"]
`)
	cmd.Stdin = strings.NewReader(linuxCare)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	now := time.Now()
	last := now.Add(-25 * time.Hour)
	if listFreshness("1d", last, last, now, "inactive") != "" || listFreshness("1d", last, now, now, "activating") != "" || listFreshness("1d", last, now, now, "failed") == "" {
		t.Fatal("distinguish randomized start from a missed due refresh")
	}
	if listFreshness("1d", now.Add(-49*time.Hour), last.Add(-48*time.Hour), now, "inactive") == "" || listFreshness("always", last, now, now, "inactive") == "" || listFreshness("1d", time.Time{}, last, now, "inactive") == "" {
		t.Fatal("missing or stale package lists")
	}
}

func TestAPTSignature(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "policy")
	signature := func() string { return aptSignature(filepath.Join(dir, "*")) }
	if err := os.WriteFile(file, []byte("old"), 0644); err != nil {
		t.Fatal(err)
	}
	before := signature()
	now := time.Now()
	cached := aptReport{signature: before, at: now}
	if !cached.reusable(before, now.Add(23*time.Hour)) || cached.reusable(before, now.Add(24*time.Hour)) {
		t.Fatal("expected daily refresh")
	}
	vendor := filepath.Join(dir, "dgx")
	if err := os.Mkdir(vendor, 0755); err != nil {
		t.Fatal(err)
	}
	if cached.reusable(signature(), now) {
		t.Fatal("missed vendor directory")
	}
	if err := os.Remove(vendor); err != nil {
		t.Fatal(err)
	}
	if before == "" || signature() != before {
		t.Fatal("unstable snapshot")
	}
	if err := os.WriteFile(filepath.Join(dir, "new"), []byte("new"), 0644); err != nil {
		t.Fatal(err)
	}
	if signature() == before {
		t.Fatal("missed added policy")
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if signature() == before {
		t.Fatal("missed replaced policy")
	}
}

//go:build !windows

package cutover

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// drainFleet is a process-mode fixture for the cutover's drain phase: four
// worker hosts (the queue's among them), host-x already off for repair. A
// fake r6.77 CLI logs every call and refuses a planned drain (`host off`
// without --stop) of the hosts in refuse, as r6.77 does for the last host
// able to start open production work; a fake export answers the drain's
// advance check with refusals.
type drainFleet struct {
	t                       *testing.T
	root, config, stage     string
	calls, refuse, refusals string
	plan                    string
}

func newDrainFleet(t *testing.T) *drainFleet {
	for _, tool := range []string{"bash", "python3", "sqlite3"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not installed", tool)
		}
	}
	f := &drainFleet{t: t, root: t.TempDir()}
	home := func(h string) string { return filepath.Join(f.root, h) }
	m := func(h string) string { return filepath.Join(home(h), ".local/share/mycelium") }
	f.stage = filepath.Join(m("q"), ".v7-cutover")
	f.calls, f.refuse, f.refusals, f.plan = filepath.Join(f.root, "calls"), filepath.Join(f.root, "refuse"), filepath.Join(f.root, "refusals"), filepath.Join(f.root, "plan")
	write := func(path, data string, mode os.FileMode) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), mode); err != nil {
			t.Fatal(err)
		}
	}
	hosts := []string{"q", "a", "b", "x"}
	cfg := fmt.Sprintf("WORK=%q\nR677_REF=r6.77\nQUEUE=q\nHOSTS=%q\n", filepath.Join(f.root, "work"), strings.Join(hosts, " "))
	for _, h := range hosts {
		write(filepath.Join(m(h), "worker/config.json"), fmt.Sprintf(`{"role":"worker","host_id":"host-%s"}`, h), 0o600)
		roles := "worker"
		if h == "q" {
			roles = "queue worker"
		}
		cfg += fmt.Sprintf("SH_%s=\"env HOME='%s'\"\nROLES_%s=%q\nSVC_%s=process\n", h, home(h), h, roles, h)
	}
	db := filepath.Join(f.root, "r677.db")
	if out, err := exec.Command("sqlite3", db, "create table t(x)").CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	os.MkdirAll(filepath.Join(f.root, "files/blobs"), 0o700)
	write(filepath.Join(m("q"), "queue/config.json"), fmt.Sprintf(`{"role":"queue","db":%q,"file_store":%q}`, db, filepath.Join(f.root, "files")), 0o600)
	write(filepath.Join(m("q"), "queue/myce"), fmt.Sprintf(`#!/bin/sh
echo "$*" >> %[1]q
case "$1 $2" in
"host off")
	case " $* " in *" --stop "*) ;; *)
		if grep -qx "$3" %[2]q 2>/dev/null; then echo "production_work_open: drain would strand open production work" >&2; exit 1; fi ;;
	esac ;;
"host status") [ "$3" = host-x ] && echo '{"policy":{"mode":"drained","reason":"repair bay","expected_return":"2026-12-20T00:00:00Z"}}' ;;
"status --json") echo '{"jobs":[]}' ;;
esac
exit 0
`, f.calls, f.refuse), 0o700)
	write(filepath.Join(f.stage, "export"), fmt.Sprintf("#!/bin/sh\nprintf '%%s' \"$MYCE_EXPORT_DRAIN\" > %q\ncp %q \"$MYCE_EXPORT_DIR/drain-refusals.txt\"\n", f.plan, f.refusals), 0o700)
	write(f.refusals, "", 0o600)
	write(filepath.Join(f.stage, "off-before.txt"), "host-x\n", 0o600)
	write(filepath.Join(f.stage, "off-context.json"), `{"host-x":{"mode":"drained","reason":"repair bay","expected_return":"2026-12-20T00:00:00Z"}}`, 0o600)
	f.config = filepath.Join(f.root, "config.sh")
	write(f.config, cfg, 0o600)
	return f
}

func (f *drainFleet) drain() (string, []string, error) {
	f.t.Helper()
	os.Remove(f.calls)
	script, _ := filepath.Abs("../../scripts/v7-cutover.sh")
	out, err := exec.Command("bash", script, f.config, "drain").CombinedOutput()
	data, _ := os.ReadFile(f.calls)
	var calls []string
	for _, l := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if l != "" {
			calls = append(calls, strings.TrimSuffix(l, " --config "+filepath.Join(f.root, "q/.local/share/mycelium/queue/config.json")))
		}
	}
	return string(out), calls, err
}

func writes(calls []string) []string {
	var out []string
	for _, c := range calls {
		if strings.HasPrefix(c, "host off") || strings.HasPrefix(c, "host on") {
			out = append(out, c)
		}
	}
	return out
}

// r6.77 refuses a planned drain of the last host able to start open
// production work. The drain asks r6.77's own predicate first and refuses
// before it touches any host; a refusal that still comes partway (work
// submitted since the check) turns the hosts it drained back on. A host
// already off is never drained again and keeps its own reason and expected
// return.
func TestDrainNeverLeavesTheFleetPartlyDrained(t *testing.T) {
	t.Parallel()
	f := newDrainFleet(t)

	os.WriteFile(f.refusals, []byte("host-b\tqueued production job prod0001 (project proj) has no other enabled host that can start it\n"), 0o600)
	out, calls, err := f.drain()
	if err == nil || !strings.Contains(out, "r6.77 refuses to drain host host-b: queued production job prod0001") {
		t.Fatalf("drain passed a refused plan: %v\n%s", err, out)
	}
	if w := writes(calls); len(w) != 0 {
		t.Fatalf("a refused plan touched hosts: %q", w)
	}
	if plan, _ := os.ReadFile(f.plan); strings.TrimSpace(string(plan)) != "host-q host-a host-b" {
		t.Fatalf("drain plan %q; an already-off host is not part of it", plan)
	}

	os.WriteFile(f.refusals, nil, 0o600)
	os.WriteFile(f.refuse, []byte("host-b\n"), 0o600)
	out, calls, err = f.drain()
	want := []string{"host off host-q --reason v7 cutover", "host off host-a --reason v7 cutover", "host off host-b --reason v7 cutover", "host on host-q", "host on host-a"}
	if err == nil || strings.Join(writes(calls), "\n") != strings.Join(want, "\n") || !strings.Contains(out, "turned back on: host-q host-a") {
		t.Fatalf("partway refusal: %v\nwrites %q\nwant %q\n%s", err, writes(calls), want, out)
	}

	os.Remove(f.refuse)
	out, calls, err = f.drain()
	want = []string{"host off host-q --reason v7 cutover", "host off host-a --reason v7 cutover", "host off host-b --reason v7 cutover",
		"host off host-q --stop --reason v7 cutover", "host off host-a --stop --reason v7 cutover", "host off host-b --stop --reason v7 cutover",
		"host off host-x --stop --reason repair bay --expected-return 2026-12-20T00:00:00Z"}
	if err != nil || strings.Join(writes(calls), "\n") != strings.Join(want, "\n") {
		t.Fatalf("drain: %v\nwrites %q\nwant %q\n%s", err, writes(calls), want, out)
	}
}

// Preflight records which hosts are already off and their own maintenance;
// rollback puts an already-drained host back as it was, after the stop
// phase disabled it.
func TestAlreadyOffHostsKeepTheirMaintenance(t *testing.T) {
	t.Parallel()
	f := newDrainFleet(t)
	os.Remove(filepath.Join(f.stage, "off-before.txt"))
	os.Remove(filepath.Join(f.stage, "off-context.json"))
	data, err := os.ReadFile("../../scripts/v7-cutover.sh")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, ok := strings.Cut(string(data), "python3 - \"$S\" $ids <<PY\n")
	record, _, ok2 := strings.Cut(rest, "\nPY'")
	if !ok || !ok2 {
		t.Fatal("the script has no preflight record of hosts already off")
	}
	home := filepath.Join(f.root, "q")
	sh := "S=" + f.stage + "\npython3 - \"$S\" host-q host-x <<PY\n" + record + "\nPY\n"
	cmd := exec.Command("sh", "-c", sh)
	cmd.Env = append(os.Environ(), "HOME="+home)
	if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), "already off: host-x") {
		t.Fatalf("preflight record: %v %s", err, out)
	}
	if got, _ := os.ReadFile(filepath.Join(f.stage, "off-before.txt")); string(got) != "host-x\n" {
		t.Fatalf("off-before %q", got)
	}

	os.Remove(f.calls)
	cmd = exec.Command("sh", "-c", "SVC=process\n"+remoteLib(t)+"\nrestore_off host-x && restore_off host-q")
	cmd.Env = append(os.Environ(), "HOME="+home)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("restore_off: %v %s", err, out)
	}
	calls, _ := os.ReadFile(f.calls)
	if want := "host off host-x --reason repair bay --expected-return 2026-12-20T00:00:00Z --config " + filepath.Join(home, ".local/share/mycelium/queue/config.json") + "\n"; string(calls) != want {
		t.Fatalf("rollback restore wrote %q, want %q", calls, want)
	}
}

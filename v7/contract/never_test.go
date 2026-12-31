package contract

import (
	"strings"
	"testing"
)

// What the old and the new list of these reasons disagreed on.
func TestNever(t *testing.T) {
	linux := ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}
	m := MachineView{ID: "m", Inventory: Inventory{LogicalCPUs: 8, Kind: MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}},
		Tools: []string{"git"}, ToolsAsked: []string{"git", "ffmpeg"}}}
	failed := Variant{Target: linux, Extension: "x"}
	m.Ready = []string{FailedKey(failed)}
	for _, c := range []struct {
		name          string
		job           JobView
		v             Variant
		lasts         string // the reason that holds whatever the machine reports next
		now, pendings string // what the machine's report adds
	}{
		{name: "nothing in the way", v: Variant{Target: linux}},
		{name: "another system", v: Variant{Target: ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}}, lasts: "linux/amd64 can't run darwin/arm64/cpu"},
		{name: "a form its worker does not know", v: Variant{Target: linux, Form: &Form{Kind: FormFiles}}, lasts: "cannot run this form (files)"},
		{name: "a source in parts, which its older worker can't unpack", job: JobView{SourceInParts: true}, v: Variant{Target: linux}, lasts: "its Mycelium is too old"},
		{name: "a pin", job: JobView{PinHost: "other"}, v: Variant{Target: linux}, lasts: "pinned it to other"},
		{name: "a form made to leave the pin", job: JobView{PinHost: "other", Allowed: []string{"other"}}, v: Variant{Target: linux, Form: &Form{Kind: FormAway, Private: true}}},
		{name: "a class the machine is closed to, for a form that may leave a pin", job: JobView{Closed: Policy{MachineClasses: map[string][]string{"m": {"production"}}}.Closed("test")},
			v: Variant{Target: linux, Form: &Form{Kind: FormAway, Private: true}}, lasts: "take only production jobs, and this one is test"},
		{name: "a checkpoint of another system", job: JobView{ResumeTargets: []ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "cpu"}}}, v: Variant{Target: linux}, lasts: "checkpoint cannot resume"},
		{name: "a tool it lacks", v: Variant{Target: linux, Tools: []string{"git", "ffmpeg"}}, now: "missing tool ffmpeg"},
		{name: "a tool nobody looked for", v: Variant{Target: linux, Tools: []string{"sox"}}, pendings: "sox"},
		{name: "a failed check", v: failed, now: "qualification check of extension x failed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			why, _ := c.job.Never(&c.v, &m, true)
			if (why == "") != (c.lasts == "") || !strings.Contains(why, c.lasts) {
				t.Errorf("lasting: %q, want %q", why, c.lasts)
			}
			why, pending := c.job.Never(&c.v, &m, false)
			if want := c.lasts + c.now; (why == "") != (want == "") || !strings.Contains(why, want) || pending != c.pendings {
				t.Errorf("now: %q pending %q, want %q pending %q", why, pending, want, c.pendings)
			}
		})
	}
}

// A worker that has just started reports in before it knows its sandbox. That
// must not turn away work only it can run.
func TestNeverWaitsForTheLauncherCheck(t *testing.T) {
	linux := ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}
	m := MachineView{ID: "m", Inventory: Inventory{LogicalCPUs: 8, Kind: MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}}}
	v := Variant{Target: linux, Isolation: "sandboxed"}
	var j JobView
	m.Sample.LauncherPending = true
	if why, _ := j.Never(&v, &m, true); why != "" {
		t.Errorf("while the launcher is being checked: %q", why)
	}
	m.Sample.LauncherPending = false
	if why, _ := j.Never(&v, &m, true); why != "no sandbox" {
		t.Errorf("after the check: %q, want no sandbox", why)
	}
}

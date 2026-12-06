package myce

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Status text is built from clauses: a line is its non-empty clauses joined
// by one separator, and free text is folded to one line before it is shown.

func clauses(sep string, parts ...string) string {
	return strings.Join(slices.DeleteFunc(parts, func(s string) bool { return s == "" }), sep)
}

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

// truncated bounds s to n runes, marking the cut.
func truncated(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n-3]) + "..."
	}
	return s
}

// compactLine bounds a free-form reason to a line; status JOB_ID has it whole.
func compactLine(s string) string { return truncated(oneLine(s), 160) }

// when is format applied to args, or "" when ok is false.
func when(ok bool, format string, args ...any) string {
	if !ok {
		return ""
	}
	return fmt.Sprintf(format, args...)
}

// jobReason is a job's one current reason and next action, as every view
// prints them: its hold (the plan's reason, or a paused job's lifecycle hold)
// with its evidence, else its finding, recovery or lifecycle state.
func jobReason(j *Job) (reason, next string) {
	hold := JobHold(j)
	switch {
	case j.Finding != nil && (hold == nil || j.DiagnosticCode == deadEndWait):
		return j.Finding.What, j.Finding.Action
	case hold != nil && hold.Reason != "":
		return holdReason(hold), hold.Next
	case hold == nil && j.HealthRecovery != nil:
		return j.HealthRecovery.Summary, j.HealthRecovery.NextStep
	}
	idle := map[string]string{"queued": "waiting for a hypha to take this job", "running": "running now", "stopping": "waiting for this attempt to stop"}
	if hold == nil && j.Reason != "" {
		return j.Reason, ""
	}
	return idle[j.State], ""
}

// JobHold is a queued job's plan reason or a paused job's lifecycle hold.
func JobHold(j *Job) *Hold {
	if j.State == "paused" && j.Hold == nil {
		return pauseHold(j)
	}
	if j.State == "queued" || j.State == "paused" {
		return j.Hold
	}
	return nil
}

// JobStatusLine is the state, reason and next action, then checkpoint facts,
// as sentences.
func JobStatusLine(j *Job) string {
	reason, next := jobReason(j)
	var conversion, verified string
	if f := j.CheckpointConversionFailure; f != nil {
		generation := ""
		if f.AttemptedGeneration != nil {
			generation = fmt.Sprintf(" of generation %d", *f.AttemptedGeneration)
		}
		conversion = fmt.Sprintf("Checkpoint conversion%s failed during %s (%s)", generation, f.Phase, f.Reason)
	}
	if c := j.LastVerifiedCheckpoint; c != nil {
		verified = fmt.Sprintf("Last verified checkpoint generation %d", c.Generation)
		if c.At != nil {
			verified += " at " + c.At.UTC().Format(time.RFC3339)
		}
	}
	head := clauses(" on ", JobState(j), j.Machine)
	if reason == "" && next != "" {
		head, next = head+"; next: "+oneLine(next), ""
	}
	return clauses(". ", head, clauses("; next: ", oneLine(reason), oneLine(next)), conversion, verified)
}

// JobReason is the reason and action with recovery, isolation refusals and
// worker cleanup appended, as wait and run print it.
func JobReason(j *Job) string {
	if j.Finding != nil && j.DiagnosticCode == deadEndWait {
		return j.Finding.Text()
	}
	reason, next := jobReason(j)
	held := JobHold(j) != nil
	if j.Finding != nil && !held {
		reason, next = j.Finding.Text(), ""
	}
	var recovery []string // Unless recovery already is the reason.
	if r := j.HealthRecovery; r != nil && (held || j.Finding != nil) {
		recovery = []string{r.Summary, r.NextStep}
	}
	refused := when(j.State == "queued" && len(j.NativeIsolationRefusals) != 0, "native isolation refused on %s", nativeIsolationRefusalDetails(j))
	return clauses("; ", append(append([]string{clauses("; next: ", reason, next)}, recovery...), refused, cleanupClause(j))...)
}

func cleanupClause(j *Job) string {
	if c := j.WorkerDataCleanup; c != nil {
		return "worker data cleanup: " + c.State
	}
	return ""
}

func JobState(j *Job) string {
	check := when(j.Spec.ExtensionCheck != nil, "internal extension check")
	return clauses(" · ", check, displayState(j.State), when(j.Attempt > 0, "attempt %d", j.Attempt))
}

func displayState(state string) string { return cmp.Or(strings.ReplaceAll(state, "_", " "), "unknown") }

// ShortID is the shortest prefix of id that the queue resolves back to it, so
// a printed ID can be pasted into any job command.
func ShortID(id string) string { return id[:min(len(id), jobPrefixLength)] }

// elapsed is whole seconds, or "<1s" for a positive span under one.
func elapsed(start, end time.Time) string {
	if d := end.Sub(start); d > 0 && d < time.Second {
		return "<1s"
	}
	return max(0, end.Sub(start)).Truncate(time.Second).String()
}

// availability rules, first match wins: what a machine's facts say about
// taking new work.
var availabilityRules = []func(m *Machine) string{
	func(m *Machine) string { return when(m.Disabled != "", "disabled by operator") },
	func(m *Machine) string { return when(m.Gone, "offline; waiting for this hypha to return") },
	func(m *Machine) string { return when(m.Leaving, "leaving; no new work") },
	func(m *Machine) string {
		if !m.Recovering {
			return ""
		}
		since := ""
		if m.RecoveringSince != nil {
			since = " since " + m.RecoveringSince.UTC().Format(time.RFC3339)
		}
		return clauses("; ", when(m.Suspect, "suspect; waiting for worker contact"), "recovering saved attempts; no new work"+since,
			when(m.RecoveryNeedsAttention, "needs attention (recovery longer than 2 minutes)"))
	},
	func(m *Machine) string { return when(m.Suspect, "suspect; waiting for worker contact; no new work") },
	func(m *Machine) string { return when(m.GPU == "cpu", "%s", m.CPUCapacityReason) },
	inventoryWaitingReason,
	capabilityUnavailableReason,
	func(m *Machine) string {
		if a := machineAvailability(m); a != nil && !a.Available {
			return availabilityWords(a.Reason)
		}
		switch {
		case m.AdmissionReason == "planned host maintenance":
			return m.AdmissionReason
		case strings.HasPrefix(m.AdmissionReason, "maximum simultaneous jobs reached"):
			return "simultaneous job limit reached; reservations do not measure utilization"
		case m.AdmissionReason != "":
			return availabilityWords(m.AdmissionReason)
		}
		return when(m.MemoryError != "" || m.HostMemoryError != "", "waiting for memory readings")
	},
	func(m *Machine) string {
		a := machineAvailability(m)
		return when(a != nil && a.Reason == "CPU thermal coverage waived for desktop", "available for work; CPU thermal coverage waived for desktop")
	},
	func(m *Machine) string {
		return when(m.CPUIsolation == "not-enforced", "available for work; GPU isolation is not enforced for CPU work (Metal has no device mask)")
	},
}

// HyphaAvailability is a machine's availability in words, with its awake
// assertion while it is in contact.
func HyphaAvailability(m *Machine) string {
	state := "available for work"
	for _, rule := range availabilityRules {
		if words := rule(m); words != "" {
			state = words
			break
		}
	}
	if m.AwakeAssertion == nil || m.Gone || m.Suspect {
		return state
	}
	return state + "; awake assertion " + map[bool]string{true: "held", false: "released"}[*m.AwakeAssertion]
}

var availabilityPhrases = map[string]string{
	"waiting for 5 idle minutes":            "hypha in use by its owner; waiting for 5 idle minutes",
	"on battery":                            "hypha on battery; waiting for external power",
	"cooling down":                          "hypha hot; waiting to cool down",
	"owner signals stale":                   "hypha availability readings are out of date",
	"power source unavailable":              "hypha power source is unknown",
	"external power required":               "hypha needs external power",
	"owner activity unavailable":            "hypha owner activity is unknown",
	"host CPU thermal coverage unavailable": "host CPU thermal coverage unavailable",
	"heat sensing unavailable":              "hypha temperature is unknown",
}

func availabilityWords(reason string) string {
	if words, ok := availabilityPhrases[reason]; ok {
		return words
	}
	return "hypha availability is unknown"
}

var mountPhrases = map[string]string{
	"mount_probe_stalled": "stalled", "mount_probe_failed": "unreachable", mountNotMounted: "missing", "configured NAS mount missing": "missing",
	"mount_macos_approval_required": "needs macOS approval", "mount_linux_operator_required": "access denied; operator action required",
	"mount_inventory_unavailable": "inventory unavailable", "configured NAS mount inventory unavailable": "inventory unavailable",
	"mount_automount_pending": "waiting for automount confirmation",
}

// compactMountStatus names a storage mount that withholds dependent work
// while the hypha still takes other jobs.
func compactMountStatus(m *Machine) string {
	var mounts []HostMountHealth
	if h := m.HostHealth; h != nil && len(h.History) > 0 {
		mounts = h.History[len(h.History)-1].Mounts
	}
	status := ""
	for _, root := range [...]struct{ role, label string }{{"nas", "NAS mount"}, {"checkpoint", "checkpoint mount"}, {"job-files", "job-files mount"}} {
		cause := ""
		if i := slices.IndexFunc(mounts, func(h HostMountHealth) bool { return h.Root == root.role }); i >= 0 {
			cause = mountPhrases[mounts[i].Reason]
		} else if i := slices.IndexFunc(m.UnavailableRoots, func(u UnavailableRoot) bool { return u.Root == root.role }); i >= 0 {
			cause = mountPhrases[m.UnavailableRoots[i].Reason]
		}
		if cause != "" {
			status += "; " + root.label + " " + cause
		}
	}
	return status
}

// Lines is the text view: the same fields, reasons bounded to one line. The
// status page shows these same lines.
func (c CompactStatus) Lines(full bool) []string {
	var jobs, hyphas []string
	now := c.renderTime()
	for _, j := range c.Jobs {
		jobs = append(jobs, j.lines(full, now)...)
	}
	for _, p := range c.Paused {
		jobs = append(jobs, p.lines()...)
	}
	if jobs == nil {
		jobs = []string{"No jobs yet."}
	}
	for _, h := range c.Hyphas {
		hyphas = append(hyphas, "hypha "+h.ID+": "+h.summary())
		for _, d := range h.details() {
			hyphas = append(hyphas, "  "+d)
		}
	}
	return slices.Concat([]string{c.header()}, c.noticeLines(), jobs, hyphas, c.footerLines())
}

func (c CompactStatus) renderTime() time.Time {
	if c.Freshness != nil && !c.Freshness.ServedAt.IsZero() {
		return c.Freshness.ServedAt
	}
	return c.Now
}

var compactGroups = []string{"running", "waiting", "paused", "other"}

func (c CompactStatus) header() string {
	total, groups := 0, []string{}
	for _, g := range compactGroups {
		total += c.Counts[g]
		groups = append(groups, when(c.Counts[g] > 0, "%d %s", c.Counts[g], g))
	}
	counts := clauses(" · ", append([]string{fmt.Sprintf("jobs: %d current / %d retained", total, c.RetainedJobs)}, groups...)...)
	return counts + "; " + c.Detail
}

// noticeLines are the fleet-wide facts shown before the jobs.
func (c CompactStatus) noticeLines() []string {
	var out []string
	add := func(s string) {
		if s != "" {
			out = append(out, s)
		}
	}
	if r := c.QueueRuntime; r != nil {
		age := ""
		if r.AgeSeconds != nil {
			age = fmt.Sprintf("age=%.1fs", *r.AgeSeconds)
		}
		add(clauses(" ", "queue runtime: "+r.State, when(r.Session != "", "session=%s", r.Session), age, when(r.Failure != "", "failure=%s", r.Failure)))
	}
	for _, host := range slices.Sorted(maps.Keys(c.HostStates)) {
		add("host " + host + ": " + c.HostStates[host])
	}
	for _, f := range c.Operator {
		add("operator: " + f)
	}
	add(when(len(c.RejectedRequests) > 0, "rejected requests: %d kinds; detail: myce status --json", len(c.RejectedRequests)))
	for _, n := range c.Notify {
		add(fmt.Sprintf("notify %s job %s (%s): %s", n.Target, ShortID(n.JobID), n.Project, n.Finding.Text()))
	}
	for _, h := range c.NotQuiescent {
		holders := make([]string, 0, len(h.Attempts)+len(h.Other))
		for _, a := range h.Attempts {
			holders = append(holders, clauses(" ", "job "+ShortID(a.JobID), a.Name, fmt.Sprintf("attempt %d %s", a.Attempt, a.State), when(a.Reason != "", "(%s)", a.Reason)))
		}
		add(fmt.Sprintf("not quiescent %s (%s): %s", h.Host, h.Mode, strings.Join(append(holders, h.Other...), "; ")))
	}
	add(c.Warning)
	return out
}

// footerLines are the plan's age, alert totals, the queue release and fleet
// upgrade progress.
func (c CompactStatus) footerLines() []string {
	var plan, delivery, alerts, release string
	if f := c.Freshness; f != nil {
		plan = when(f.PlanRefreshing, "plan: refresh in progress")
		if plan == "" && f.PlanAgeSeconds != nil {
			plan = fmt.Sprintf("plan: %.0fs old", *f.PlanAgeSeconds)
		}
	}
	if c.AlertDelivery != nil {
		delivery = c.AlertDelivery.Summary()
	}
	active := 0
	for _, g := range c.Alerts {
		active += g.Count
	}
	alerts = when(len(c.Alerts) > 0, "alerts: %d active in %d kinds; detail: myce status --sections alerts", active, len(c.Alerts))
	release = when(c.QueueRelease.Version != "", "queue release: %s (%s)", c.QueueRelease.Version, c.QueueRelease.Commit)
	return slices.DeleteFunc(append([]string{plan, delivery, alerts, release}, c.FleetUpgrade...), func(s string) bool { return s == "" })
}

// lines is the job's row and its unclipped next action and finding.
func (j CompactJob) lines(full bool, now time.Time) []string {
	id := j.ID
	if !full {
		id = ShortID(id)
	}
	title := fmt.Sprintf("%s %s [%s/%s] %s", id, j.Name, j.Project, j.Class, clauses(" · ", displayState(j.State), when(j.Attempt > 0, "attempt %d", j.Attempt)))
	title = clauses(" on ", title, j.Machine)
	if j.Since != nil {
		switch j.State {
		case "queued":
			title += " waited " + elapsed(*j.Since, now)
		case "running", "stopping":
			title += " running for " + elapsed(*j.Since, now)
		}
	}
	findingIsReason := j.Finding != nil && j.Finding.What == j.Reason && j.Finding.Action == j.Next
	var reason, stall, key string
	if !findingIsReason {
		reason = compactLine(j.Reason)
	}
	if j.Stall != nil {
		stall = j.Stall.String()
	}
	key = when(j.SubmissionKey != "", "submission_key=%q", j.SubmissionKey)
	out := []string{clauses("; ", title, reason, j.StatusStartup.text(now), stall, key)}
	if j.Next != "" && !findingIsReason {
		out = append(out, "  next: "+j.Next)
	}
	if j.Finding != nil {
		out = append(out, "  "+j.Finding.Text())
	}
	return out
}

func (s *StatusStartup) text(now time.Time) string {
	if s == nil {
		return ""
	}
	if s.StartCapacityWaiting {
		return fmt.Sprintf("%.0fs left to start (paused for capacity)", s.StartCapacityBudget.Seconds())
	}
	return fmt.Sprintf("%.0fs left to start", max(0, s.StartBy.Sub(now).Seconds()))
}

func (p CompactPaused) lines() []string {
	head := fmt.Sprintf("paused %d %s: %s", p.Count, p.Project, compactLine(p.Reason))
	if p.Next == "" {
		return []string{head}
	}
	return []string{head, "  next: " + p.Next}
}

// summary is the hypha's one line after its ID.
func (h CompactHypha) summary() string {
	var ram, cpu string
	if h.HostRAMGB != nil {
		ram = fmt.Sprintf("host RAM %.1f GiB for admission", *h.HostRAMGB)
	}
	if h.CPU != nil {
		cpu = fmt.Sprintf("CPU %d/%d cores free", *h.FreeCPU, *h.CPU)
	}
	return clauses("; ", fmt.Sprintf("%s, %.1f GiB free, %s", h.GPU, h.FreeMemoryGB, h.Availability), ram, cpu,
		when(h.ControlPlaneCPUCores > 0, "control plane uses %.2f CPU cores", h.ControlPlaneCPUCores),
		when(h.Running > 0, "running %d", h.Running), when(h.Release != "", "release %s", h.Release),
		when(h.FleetProofIssue != "", "fleet runtime proof unavailable: %s", h.FleetProofIssue))
}

// details are the hypha's memory, containment, publication and preparation
// lines.
func (h CompactHypha) details() []string {
	var containment []string
	if h.MemoryContainment != nil {
		containment = []string{h.MemoryContainment.String()}
	}
	lines := append(h.MemoryShadow.lines(), containment...)
	for _, p := range h.ResultPublications {
		lines = append(lines, p.String())
	}
	for _, key := range h.Preparing {
		lines = append(lines, "preparing "+key)
	}
	return lines
}

// statusPageView is the web page's document: the default status, plus seven
// days of usage when the page asks for the usage section.
type statusPageView struct {
	CompactStatus
	Usage UsageReport
}

// statusPageData is what the template renders: the text view's own lines
// laid out per section.
type statusPageData struct {
	Header, Detail  string
	Notices, Footer []string
	Hyphas          []statusPageHypha
	Jobs            []statusPageJob
	Paused          []CompactPaused
	Usage           UsageReport
}

type statusPageJob struct {
	CompactJob
	Lines []string
}

type statusPageHypha struct {
	ID, Platform, Badge, Summary string
	Details                      []string
}

func (v statusPageView) page() statusPageData {
	d := statusPageData{Header: v.header(), Detail: v.Detail, Notices: v.noticeLines(), Footer: v.footerLines(), Paused: v.Paused, Usage: v.Usage}
	now := v.renderTime()
	for _, j := range v.Jobs {
		d.Jobs = append(d.Jobs, statusPageJob{j, j.lines(true, now)})
	}
	for _, h := range v.Hyphas {
		badge, _, _ := strings.Cut(h.Availability, ";") // The first clause; the summary has it whole.
		d.Hyphas = append(d.Hyphas, statusPageHypha{h.ID, cmp.Or(h.GPU, "platform unknown"), badge, h.summary(), h.details()})
	}
	return d
}

var statusPage = template.Must(template.New("status").Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="color-scheme" content="light dark">
<title>Mycelium status</title>
<style>
:root{--bg:#f5f7f6;--card:#fff;--ink:#17221d;--muted:#63716a;--line:#d7dfda;--accent:#176b52;--warn:#fff4d9}
@media(prefers-color-scheme:dark){:root{--bg:#101512;--card:#171e1a;--ink:#e8efeb;--muted:#9caaa2;--line:#344139;--accent:#63c6a1;--warn:#3c2e16}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.45 system-ui,sans-serif}
main{max-width:1180px;margin:0 auto;padding:16px}h1{font-size:22px;margin:0}h2{font-size:16px}.muted{color:var(--muted)}
.notice{background:var(--warn);border-radius:6px;padding:8px 12px;margin:6px 0}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,300px),1fr));gap:12px}
.card{background:var(--card);border:1px solid var(--line);border-radius:7px;padding:12px;min-width:0;overflow-wrap:anywhere}.badge{color:var(--accent);font-size:12px;font-weight:650}
.job{display:grid;grid-template-columns:minmax(0,1.5fr) 90px minmax(0,1fr) minmax(0,2fr);gap:12px;padding:10px 0;border-top:1px solid var(--line)}
code{font:12px ui-monospace,monospace;color:var(--muted)}.chart{display:block;width:100%;height:110px}.chart .bar{fill:var(--accent)}.chart text{fill:var(--muted);font:9px system-ui}.samples{display:none}
@media(max-width:720px){.job{grid-template-columns:1fr}}
</style></head>
<body><main id="status-root">
<header><h1>Mycelium</h1><p class="muted">{{.Header}}</p><p class="muted" data-refresh-state>Live · every 5s</p></header>
{{range .Notices}}<div class="notice" role="status">{{.}}</div>{{end}}
<section><h2>Hyphae</h2><div class="grid">{{range .Hyphas}}<article class="card"><strong>{{.ID}}</strong> <span class="badge">{{.Badge}}</span><div class="muted">{{.Platform}}</div><div>{{.Summary}}</div>{{range .Details}}<div class="muted">{{.}}</div>{{end}}</article>{{else}}<p class="muted">No hyphae have joined your mycelium.</p>{{end}}</div></section>
<section><h2>Queue</h2><p class="muted">{{.Detail}}</p><div class="card">
{{range .Jobs}}<div class="job"><div><strong>{{.Name}}</strong><div class="muted">{{.Project}}/{{.Class}}</div><code>{{.ID}}</code></div><div>{{.State}}</div><div>{{if .Machine}}{{.Machine}}{{else}}Unassigned{{end}}</div><div>{{range .Lines}}<div>{{.}}</div>{{end}}</div></div>
{{end}}{{range .Paused}}<div class="job"><div><strong>{{.Count}} paused</strong><div class="muted">{{.Project}}</div></div><div>paused</div><div></div><div>{{.Reason}}{{if .Next}}<div>next: {{.Next}}</div>{{end}}</div></div>
{{end}}{{if not (or .Jobs .Paused)}}<p class="muted">No jobs yet.</p>{{end}}</div></section>
{{if or .Usage.Projects .Usage.Machines}}<section><h2>Last 7 days</h2>
<div class="samples">{{range .Usage.Daily}}<i data-day="{{.Date}}" data-project="{{.Project}}" data-machine="{{.Machine}}" data-gpu-hours="{{.GPUHours}}" data-busy-percent="{{with .BusyPercent}}{{.}}{{end}}"></i>{{end}}</div>
<div class="grid">{{range .Usage.Projects}}<article class="card" data-chart-kind="project" data-chart-name="{{.Name}}"><strong>{{.Name}}</strong> <span class="muted">GPU time {{printf "%.1f" .GPUHours}}h</span><svg class="chart" viewBox="0 0 280 105"></svg></article>{{end}}
{{range .Usage.Machines}}<article class="card" data-chart-kind="machine" data-chart-name="{{.Name}}"><strong>{{.Name}}</strong> <span class="muted">busy {{printf "%.0f" .BusyPercent}}%</span><svg class="chart" viewBox="0 0 280 105"></svg></article>{{end}}</div></section>{{end}}
<footer class="muted">{{range .Footer}}<div>{{.}}</div>{{end}}</footer>
</main>
<script type="module">
const ns = "http://www.w3.org/2000/svg";
function drawCharts(root) {
  const samples = [...root.querySelectorAll(".samples i")].map((el) => ({day: el.dataset.day, project: el.dataset.project, machine: el.dataset.machine, gpuHours: Number(el.dataset.gpuHours), busyPercent: Number(el.dataset.busyPercent)}));
  root.querySelectorAll("[data-chart-kind]").forEach((card) => {
    const kind = card.dataset.chartKind, metric = kind === "machine" ? "busyPercent" : "gpuHours";
    const values = samples.filter((s) => s[kind] === card.dataset.chartName).slice(-7), svg = card.querySelector("svg");
    const ceiling = kind === "machine" ? 100 : Math.max(1, ...values.map((v) => v[metric])), slot = 272 / Math.max(1, values.length);
    svg.replaceChildren(...values.flatMap((v, i) => {
      const h = Math.max(1, Math.min(78, v[metric] / ceiling * 78)), bar = document.createElementNS(ns, "rect"), label = document.createElementNS(ns, "text");
      Object.entries({class: "bar", x: 5 + i * slot, y: 84 - h, width: Math.max(5, slot - 7), height: h}).forEach(([k, val]) => bar.setAttribute(k, val));
      label.setAttribute("x", 5 + i * slot); label.setAttribute("y", 100); label.textContent = v.day;
      return [bar, label];
    }));
  });
}
drawCharts(document);
async function refresh() {
  if (document.hidden) return;
  try {
    const response = await fetch(location.pathname + location.search, {cache: "no-store", credentials: "same-origin"});
    if (!response.ok) throw new Error("HTTP " + response.status);
    const next = new DOMParser().parseFromString(await response.text(), "text/html").querySelector("#status-root");
    document.querySelector("#status-root").replaceWith(next);
    drawCharts(document);
  } catch (error) {
    document.querySelector("[data-refresh-state]").textContent = "Refresh paused";
  }
}
setInterval(refresh, 5000);
</script></body></html>`))

// Previous releases' operator instructions name commands this CLI replaced.
// Each rule rewrites one; stored evidence keeps the original wording.
var adviceRules = []struct {
	old  *regexp.Regexp
	with string
}{
	{regexp.MustCompile("after repair clear it on the host with `myce device clear-quarantine [^`]+`, or reboot \\(a new boot clears it\\)"), "after repair, confirm work and cleanup have settled, then reboot the host"},
	{regexp.MustCompile(regexp.QuoteMeta("run myce exclude remove ")), "use the owner API to remove exclusion "},
	{regexp.MustCompile(regexp.QuoteMeta("myce exclude remove ")), "remove the exclusion via the owner API for "},
	{regexp.MustCompile(regexp.QuoteMeta("myce resolve to check compatibility")), "myce spec check --resolve FILE to check compatibility"},
}

func StatusAdvice(text string) string {
	for _, r := range adviceRules {
		text = r.old.ReplaceAllLiteralString(text, r.with)
	}
	return text
}

// StatusTextWriter rewrites advice in text output.
type StatusTextWriter struct{ io.Writer }

func (w StatusTextWriter) Write(p []byte) (int, error) {
	_, err := fmt.Fprint(w.Writer, StatusAdvice(string(p)))
	return writeAll(p, err)
}

// writeAll reports p consumed whole once its rendering succeeded.
func writeAll(p []byte, err error) (int, error) {
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

// StatusJSONWriter rewrites only advice strings, keeping every other byte of
// the document: field order, numbers and unknown fields.
type StatusJSONWriter struct{ io.Writer }

func (w StatusJSONWriter) Write(p []byte) (int, error) {
	return writeAll(p, w.writeJSON(bytes.NewReader(p)))
}

func (w StatusJSONWriter) writeJSON(src io.Reader) error {
	var pending bytes.Buffer
	out := bufio.NewWriter(w.Writer)
	decoder := json.NewDecoder(io.TeeReader(src, &pending))
	decoder.UseNumber()
	type frame struct {
		object    bool
		key       string
		authored  bool // inside a spec, where any key is author text
		expectKey bool
	}
	var stack []frame
	var offset int64
	err := readJSONDocument(decoder, func(token json.Token) error {
		end := decoder.InputOffset()
		raw := pending.Next(int(end - offset))
		offset = end
		var top *frame
		if len(stack) > 0 {
			top = &stack[len(stack)-1]
		}
		switch t := token.(type) {
		case json.Delim:
			if t == '{' || t == '[' {
				f := frame{object: t == '{', expectKey: t == '{'}
				if top != nil {
					f.key, f.authored = top.key, top.authored || top.key == "spec"
					top.expectKey = top.object
				}
				stack = append(stack, f)
			} else {
				stack = stack[:len(stack)-1]
				if len(stack) > 0 {
					stack[len(stack)-1].expectKey = stack[len(stack)-1].object
				}
			}
		case string:
			if top != nil && top.object && top.expectKey {
				top.key, top.expectKey = t, false
			} else {
				if top != nil && !top.authored && statusAdviceFields[top.key] {
					if rewritten := StatusAdvice(t); rewritten != t {
						quoted, _ := json.Marshal(rewritten)
						raw = append(bytes.Clone(raw[:bytes.IndexByte(raw, '"')]), quoted...)
					}
				}
				if top != nil {
					top.expectKey = top.object
				}
			}
		default:
			if top != nil {
				top.expectKey = top.object
			}
		}
		if _, err := out.Write(raw); err != nil {
			return err
		}
		if pending.Len() == 0 {
			return out.Flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if _, err := pending.WriteTo(out); err != nil {
		return err
	}
	return out.Flush()
}

var statusAdviceFields = map[string]bool{"next": true, "next_step": true, "action": true, "actions": true, "fix": true, "notes": true, "reason": true,
	"operator_findings": true, "fleet_upgrade": true, "findings": true}

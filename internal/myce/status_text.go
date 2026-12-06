package myce

import (
	"bufio"
	"bytes"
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
	case hold == nil && j.Reason != "":
		return j.Reason, ""
	}
	switch j.State {
	case "queued":
		return "waiting for a hypha to take this job", ""
	case "running":
		return "running now", ""
	case "stopping":
		return "waiting for this attempt to stop", ""
	}
	return "", ""
}

// JobHold is a queued job's plan reason or a paused job's lifecycle hold.
func JobHold(j *Job) *Hold {
	switch j.State {
	case "queued":
		return j.Hold
	case "paused":
		if j.Hold != nil {
			return j.Hold
		}
		return pauseHold(j)
	}
	return nil
}

// JobStatusLine is the state with the job's reason and next action.
func JobStatusLine(j *Job) string {
	reason, next := jobReason(j)
	line := JobState(j)
	if j.Machine != "" {
		line += " on " + j.Machine
	}
	if reason != "" {
		line += ". " + strings.Join(strings.Fields(reason), " ")
	}
	if next != "" {
		line += "; next: " + strings.Join(strings.Fields(next), " ")
	}
	if f := j.CheckpointConversionFailure; f != nil {
		line += ". Checkpoint conversion"
		if f.AttemptedGeneration != nil {
			line += fmt.Sprintf(" of generation %d", *f.AttemptedGeneration)
		}
		line += fmt.Sprintf(" failed during %s (%s)", f.Phase, f.Reason)
	}
	if c := j.LastVerifiedCheckpoint; c != nil {
		line += fmt.Sprintf(". Last verified checkpoint generation %d", c.Generation)
		if c.At != nil {
			line += " at " + c.At.UTC().Format(time.RFC3339)
		}
	}
	return line
}

// JobReason is the reason and action with recovery, isolation refusals and
// worker cleanup appended, as wait and run print it.
func JobReason(j *Job) string {
	if j.Finding != nil && j.DiagnosticCode == deadEndWait {
		return j.Finding.Text()
	}
	reason, next := jobReason(j)
	if j.Finding != nil && (JobHold(j) == nil || j.DiagnosticCode == deadEndWait) {
		reason = j.Finding.Text()
	} else if next != "" {
		reason += "; next: " + next
	}
	parts := []string{reason}
	if r := j.HealthRecovery; r != nil && JobHold(j) != nil {
		parts = append(parts, r.Summary)
		if r.NextStep != "" {
			parts = append(parts, r.NextStep)
		}
	}
	if j.State == "queued" && len(j.NativeIsolationRefusals) != 0 {
		parts = append(parts, "native isolation refused on "+nativeIsolationRefusalDetails(j))
	}
	if c := j.WorkerDataCleanup; c != nil {
		parts = append(parts, "worker data cleanup: "+c.State)
	}
	return strings.Join(slices.DeleteFunc(parts, func(s string) bool { return s == "" }), "; ")
}

func JobState(j *Job) string {
	state := displayState(j.State)
	if j.Spec.ExtensionCheck != nil {
		state = "internal extension check · " + state
	}
	if j.Attempt > 0 {
		state += fmt.Sprintf(" · attempt %d", j.Attempt)
	}
	return state
}

func displayState(state string) string {
	if state == "" {
		return "unknown"
	}
	return strings.ReplaceAll(state, "_", " ")
}

func ShortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func elapsed(start, end time.Time) string {
	d := max(0, end.Sub(start))
	if d > 0 && d < time.Second {
		return "<1s"
	}
	return (d / time.Second * time.Second).String()
}

// compactLine bounds a free-form reason to one line; status JOB_ID has it whole.
func compactLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > 160 {
		return string(r[:157]) + "..."
	}
	return s
}

// HyphaAvailability is a machine's availability in words, from its facts.
func HyphaAvailability(m *Machine) string {
	state := hyphaAvailability(m)
	if m.AwakeAssertion == nil || m.Gone || m.Suspect {
		return state
	}
	if *m.AwakeAssertion {
		return state + "; awake assertion held"
	}
	return state + "; awake assertion released"
}

func hyphaAvailability(m *Machine) string {
	switch {
	case m.Disabled != "":
		return "disabled by operator"
	case m.Gone:
		return "offline; waiting for this hypha to return"
	case m.Leaving:
		return "leaving; no new work"
	case m.Recovering:
		state := "recovering saved attempts; no new work"
		if m.Suspect {
			state = "suspect; waiting for worker contact; " + state
		}
		if m.RecoveringSince != nil {
			state += " since " + m.RecoveringSince.UTC().Format(time.RFC3339)
		}
		if m.RecoveryNeedsAttention {
			state += "; needs attention (recovery longer than 2 minutes)"
		}
		return state
	case m.Suspect:
		return "suspect; waiting for worker contact; no new work"
	case m.CPUCapacityReason != "" && m.GPU == "cpu":
		return m.CPUCapacityReason
	}
	if why := inventoryWaitingReason(m); why != "" {
		return why
	}
	if why := capabilityUnavailableReason(m); why != "" {
		return why
	}
	a := machineAvailability(m)
	switch {
	case a != nil && !a.Available:
		return availabilityWords(a.Reason)
	case m.AdmissionReason == "planned host maintenance":
		return m.AdmissionReason
	case strings.HasPrefix(m.AdmissionReason, "maximum simultaneous jobs reached"):
		return "simultaneous job limit reached; reservations do not measure utilization"
	case m.AdmissionReason != "":
		return availabilityWords(m.AdmissionReason)
	case m.MemoryError != "" || m.HostMemoryError != "":
		return "waiting for memory readings"
	case a != nil && a.Reason == "CPU thermal coverage waived for desktop":
		return "available for work; CPU thermal coverage waived for desktop"
	case m.CPUIsolation == "not-enforced":
		return "available for work; GPU isolation is not enforced for CPU work (Metal has no device mask)"
	}
	return "available for work"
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
	out := append([]string{c.header()}, c.noticeLines()...)
	for _, j := range c.Jobs {
		out = append(out, j.lines(full, c.Now)...)
	}
	for _, p := range c.Paused {
		out = append(out, p.lines()...)
	}
	if len(c.Jobs) == 0 && len(c.Paused) == 0 {
		out = append(out, "No jobs yet.")
	}
	for _, h := range c.Hyphas {
		out = append(out, "hypha "+h.ID+": "+h.summary())
		for _, line := range h.details() {
			out = append(out, "  "+line)
		}
	}
	return append(out, c.footerLines()...)
}

func (c CompactStatus) header() string {
	header := fmt.Sprintf("jobs: %d current / %d retained", c.Counts["running"]+c.Counts["waiting"]+c.Counts["paused"]+c.Counts["other"], c.RetainedJobs)
	for _, group := range []string{"running", "waiting", "paused", "other"} {
		if c.Counts[group] > 0 {
			header += fmt.Sprintf(" · %d %s", c.Counts[group], group)
		}
	}
	return header + "; " + c.Detail
}

func (c CompactStatus) noticeLines() []string {
	var out []string
	if r := c.QueueRuntime; r != nil {
		line := "queue runtime: " + r.State
		if r.Session != "" {
			line += " session=" + r.Session
		}
		if r.AgeSeconds != nil {
			line += fmt.Sprintf(" age=%.1fs", *r.AgeSeconds)
		}
		if r.Failure != "" {
			line += " failure=" + r.Failure
		}
		out = append(out, line)
	}
	for _, host := range slices.Sorted(maps.Keys(c.HostStates)) {
		out = append(out, fmt.Sprintf("host %s: %s", host, c.HostStates[host]))
	}
	for _, finding := range c.Operator {
		out = append(out, "operator: "+finding)
	}
	if len(c.RejectedRequests) > 0 {
		out = append(out, fmt.Sprintf("rejected requests: %d kinds; detail: myce status --json", len(c.RejectedRequests)))
	}
	for _, n := range c.Notify {
		out = append(out, fmt.Sprintf("notify %s job %s (%s): %s", n.Target, ShortID(n.JobID), n.Project, n.Finding.Text()))
	}
	for _, h := range c.NotQuiescent {
		var parts []string
		for _, a := range h.Attempts {
			part := "job " + ShortID(a.JobID)
			if a.Name != "" {
				part += " " + a.Name
			}
			part += fmt.Sprintf(" attempt %d %s", a.Attempt, a.State)
			if a.Reason != "" {
				part += " (" + a.Reason + ")"
			}
			parts = append(parts, part)
		}
		out = append(out, fmt.Sprintf("not quiescent %s (%s): %s", h.Host, h.Mode, strings.Join(append(parts, h.Other...), "; ")))
	}
	if c.Warning != "" {
		out = append(out, c.Warning)
	}
	return out
}

func (c CompactStatus) footerLines() []string {
	var out []string
	if f := c.Freshness; f != nil && f.PlanRefreshing {
		out = append(out, "plan: refresh in progress")
	} else if f != nil && f.PlanAgeSeconds != nil {
		out = append(out, fmt.Sprintf("plan: %.0fs old", *f.PlanAgeSeconds))
	}
	if c.AlertDelivery != nil {
		out = append(out, c.AlertDelivery.Summary())
	}
	if len(c.Alerts) > 0 {
		total := 0
		for _, g := range c.Alerts {
			total += g.Count
		}
		out = append(out, fmt.Sprintf("alerts: %d active in %d kinds; detail: myce status --sections alerts", total, len(c.Alerts)))
	}
	if c.QueueRelease.Version != "" {
		out = append(out, fmt.Sprintf("queue release: %s (%s)", c.QueueRelease.Version, c.QueueRelease.Commit))
	}
	return append(out, c.FleetUpgrade...)
}

// lines is the job's row and its unclipped next action and finding.
func (j CompactJob) lines(full bool, now time.Time) []string {
	id := j.ID
	if !full {
		id = ShortID(id)
	}
	line := fmt.Sprintf("%s %s [%s/%s] %s", id, j.Name, j.Project, j.Class, displayState(j.State))
	if j.Attempt > 0 {
		line += fmt.Sprintf(" · attempt %d", j.Attempt)
	}
	if j.Machine != "" {
		line += " on " + j.Machine
	}
	if j.Since != nil && j.State == "queued" {
		line += " waited " + elapsed(*j.Since, now)
	} else if j.Since != nil && (j.State == "running" || j.State == "stopping") {
		line += " running for " + elapsed(*j.Since, now)
	}
	findingIsReason := j.Finding != nil && j.Finding.What == j.Reason && j.Finding.Action == j.Next
	if j.Reason != "" && !findingIsReason {
		line += "; " + compactLine(j.Reason)
	}
	if j.Stall != nil {
		line += "; " + j.Stall.String()
	}
	if j.SubmissionKey != "" {
		line += fmt.Sprintf("; submission_key=%q", j.SubmissionKey)
	}
	out := []string{line}
	if j.Next != "" && !findingIsReason {
		out = append(out, "  next: "+j.Next)
	}
	if j.Finding != nil {
		out = append(out, "  "+j.Finding.Text())
	}
	return out
}

func (p CompactPaused) lines() []string {
	out := []string{fmt.Sprintf("paused %d %s: %s", p.Count, p.Project, compactLine(p.Reason))}
	if p.Next != "" {
		out = append(out, "  next: "+p.Next)
	}
	return out
}

func (h CompactHypha) summary() string {
	line := fmt.Sprintf("%s, %.1f GiB free, %s", h.GPU, h.FreeMemoryGB, h.Availability)
	if h.HostRAMGB != nil {
		line += fmt.Sprintf("; host RAM %.1f GiB for admission", *h.HostRAMGB)
	}
	if h.CPU != nil {
		line += fmt.Sprintf("; CPU %d/%d cores free", *h.FreeCPU, *h.CPU)
	}
	if h.ControlPlaneCPUCores > 0 {
		line += fmt.Sprintf("; control plane uses %.2f CPU cores", h.ControlPlaneCPUCores)
	}
	if h.Running > 0 {
		line += fmt.Sprintf("; running %d", h.Running)
	}
	if h.Release != "" {
		line += "; release " + h.Release
	}
	if h.FleetProofIssue != "" {
		line += "; fleet runtime proof unavailable: " + string(h.FleetProofIssue)
	}
	return line
}

func (h CompactHypha) details() []string {
	out := h.MemoryShadow.lines()
	if h.MemoryContainment != nil {
		out = append(out, h.MemoryContainment.String())
	}
	for _, p := range h.ResultPublications {
		out = append(out, p.String())
	}
	for _, p := range h.Preparing {
		out = append(out, "preparing "+p)
	}
	return out
}

// statusPageView is the web page: the default document, plus seven days of
// usage when the page asks for the usage section.
type statusPageView struct {
	CompactStatus
	Usage UsageReport
}

type statusPageJob struct {
	CompactJob
	Lines []string
}

type statusPageHypha struct {
	CompactHypha
	Badge, Summary string
	Details        []string
}

func (v statusPageView) PageJobs() []statusPageJob {
	out := make([]statusPageJob, 0, len(v.Jobs))
	for _, j := range v.Jobs {
		out = append(out, statusPageJob{j, j.lines(true, v.Now)})
	}
	return out
}

func (v statusPageView) PageHyphas() []statusPageHypha {
	out := make([]statusPageHypha, 0, len(v.Hyphas))
	for _, h := range v.Hyphas {
		badge, _, _ := strings.Cut(h.Availability, ";")
		out = append(out, statusPageHypha{h, badge, h.summary(), h.details()})
	}
	return out
}

func (v statusPageView) Header() string    { return v.header() }
func (v statusPageView) Notices() []string { return v.noticeLines() }
func (v statusPageView) Footer() []string  { return v.footerLines() }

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
<section><h2>Hyphae</h2><div class="grid">{{range .PageHyphas}}<article class="card"><strong>{{.ID}}</strong> <span class="badge">{{.Badge}}</span><div class="muted">{{if .GPU}}{{.GPU}}{{else}}platform unknown{{end}}</div><div>{{.Summary}}</div>{{range .Details}}<div class="muted">{{.}}</div>{{end}}</article>{{else}}<p class="muted">No hyphae have joined your mycelium.</p>{{end}}</div></section>
<section><h2>Queue</h2><p class="muted">{{.Detail}}</p><div class="card">
{{range .PageJobs}}<div class="job"><div><strong>{{.Name}}</strong><div class="muted">{{.Project}}/{{.Class}}</div><code>{{.ID}}</code></div><div>{{.State}}</div><div>{{if .Machine}}{{.Machine}}{{else}}Unassigned{{end}}</div><div>{{range .Lines}}<div>{{.}}</div>{{end}}</div></div>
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

// Adapt operator instructions sent by the previous release to commands this
// CLI understands. Stored evidence keeps its original wording.
var retiredStatusCommands = strings.NewReplacer(
	"run myce exclude remove ", "use the owner API to remove exclusion ",
	"myce exclude remove ", "remove the exclusion via the owner API for ",
	"myce resolve to check compatibility", "myce spec check --resolve FILE to check compatibility",
)

var retiredQuarantineAdvice = regexp.MustCompile("after repair clear it on the host with `myce device clear-quarantine [^`]+`, or reboot \\(a new boot clears it\\)")

func StatusAdvice(text string) string {
	text = retiredQuarantineAdvice.ReplaceAllString(text, "after repair, confirm work and cleanup have settled, then reboot the host")
	return retiredStatusCommands.Replace(text)
}

// AdviceWriter renders a CLI report in the requested format.
func AdviceWriter(out io.Writer, asJSON bool) io.Writer {
	if asJSON {
		return StatusJSONWriter{Writer: out}
	}
	return StatusTextWriter{Writer: out}
}

type StatusTextWriter struct{ io.Writer }

func (w StatusTextWriter) Write(p []byte) (int, error) {
	if _, err := io.WriteString(w.Writer, StatusAdvice(string(p))); err != nil {
		return 0, err
	}
	return len(p), nil
}

// StatusJSONWriter rewrites only advice strings, keeping every other byte of
// the document: field order, numbers and unknown fields.
type StatusJSONWriter struct{ io.Writer }

func (w StatusJSONWriter) Write(p []byte) (int, error) {
	if err := w.writeJSON(bytes.NewReader(p)); err != nil {
		return 0, err
	}
	return len(p), nil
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

package myce

import (
	"fmt"
	"html/template"
	"strings"
	"time"
)

// statusBefore consumes the scheduler projection, never recreates its policy.
func statusBefore(a, b *Job) bool {
	if a.PriorityPolicy.Index != b.PriorityPolicy.Index {
		return a.PriorityPolicy.Index < b.PriorityPolicy.Index
	}
	active := func(j *Job) int {
		if j.State == "running" || j.State == "stopping" {
			return 0
		}
		if j.State == "queued" {
			return 1
		}
		return 2
	}
	if active(a) != active(b) {
		return active(a) < active(b)
	}
	if a.QueueOrder != b.QueueOrder {
		if a.QueueOrder == 0 {
			return false
		}
		if b.QueueOrder == 0 {
			return true
		}
		return a.QueueOrder < b.QueueOrder
	}
	if !a.Queued.Equal(b.Queued) {
		return a.Queued.Before(b.Queued)
	}
	return a.ID < b.ID
}
func ShortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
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
func statusJobSince(j *Job) *time.Time {
	if j.State == "queued" {
		since := j.WaitingSince
		if since.IsZero() {
			since = j.Queued
		}
		if since.IsZero() {
			return nil
		}
		return &since
	}
	if j.StartedAt != nil {
		return j.StartedAt
	}
	return j.AssignedAt
}

func elapsed(start, end time.Time) string {
	d := max(0, end.Sub(start))
	if d > 0 && d < time.Second {
		return "<1s"
	}
	return (d / time.Second * time.Second).String()
}

func displayState(state string) string {
	if state == "" {
		return "unknown"
	}
	return strings.ReplaceAll(state, "_", " ")
}

// statusPageView is what the web page shows: the default status document,
// plus seven days of usage when the page asks for the usage section.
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
		out = append(out, statusPageJob{CompactJob: j, Lines: j.lines(true, v.Now)})
	}
	return out
}

func (v statusPageView) PageHyphas() []statusPageHypha {
	out := make([]statusPageHypha, 0, len(v.Hyphas))
	for _, h := range v.Hyphas {
		// The badge is the availability's first clause; the summary has it whole.
		badge, _, _ := strings.Cut(h.Availability, ";")
		out = append(out, statusPageHypha{CompactHypha: h, Badge: badge, Summary: h.summary(), Details: h.details()})
	}
	return out
}

func (v statusPageView) Header() string    { return v.header() }
func (v statusPageView) Notices() []string { return v.noticeLines() }
func (v statusPageView) Footer() []string  { return v.footerLines() }

var statusPage = template.Must(template.New("status").Parse(`<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>Mycelium status</title>
<style>
:root{color-scheme:light;--bg:#f5f7f6;--surface:#fff;--surface-2:#edf1ef;--ink:#17221d;--muted:#63716a;--line:#d7dfda;--accent:#176b52;--accent-soft:#dcefe8;--good:#18704f;--warn:#9b6410;--warn-soft:#fff4d9;--bad:#a43e3e;--bad-soft:#fde9e7;--shadow:0 1px 2px rgba(22,37,29,.06)}
*{box-sizing:border-box}html{background:var(--bg)}body{margin:0;color:var(--ink);background:var(--bg);font:14px/1.45 ui-sans-serif,system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}code{font:12px/1.4 ui-monospace,SFMono-Regular,Consolas,monospace;color:var(--muted);overflow-wrap:anywhere}h1,h2,h3,p{margin-top:0}h1{margin-bottom:2px;font-size:22px;line-height:1.2;font-weight:680}h2{margin-bottom:12px;font-size:16px}h3{font-size:14px;margin-bottom:2px}.shell{width:min(1180px,100%);margin:0 auto;padding:20px}.topbar{display:flex;align-items:flex-start;justify-content:space-between;gap:20px;margin-bottom:18px}.eyebrow,.label{color:var(--muted);font-size:11px;font-weight:650;text-transform:uppercase}.eyebrow{margin-bottom:4px}.refresh-state{display:flex;align-items:center;gap:7px;color:var(--muted);font-size:12px;white-space:nowrap}.refresh-dot{width:7px;height:7px;border-radius:50%;background:var(--good)}.refresh-state[data-error="true"] .refresh-dot{background:var(--bad)}.refresh-state[data-error="true"]{color:var(--bad)}section{margin-top:22px}.section-head{display:flex;align-items:baseline;justify-content:space-between;gap:12px}.section-head p{color:var(--muted);font-size:12px}.alerts{display:grid;gap:8px;margin:0 0 18px}.alert{border:1px solid #ead8a6;border-radius:6px;background:var(--warn-soft);padding:10px 12px;color:#684711}.alert.bad{border-color:#efc9c5;background:var(--bad-soft);color:#782d2d}.fleet{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,320px),1fr));gap:12px}.card{min-width:0;border:1px solid var(--line);border-radius:7px;background:var(--surface);box-shadow:var(--shadow)}.machine{padding:14px}.card-head{display:flex;align-items:flex-start;justify-content:space-between;gap:12px;margin-bottom:13px}.identity{min-width:0}.identity h3{overflow-wrap:anywhere}.platform{color:var(--muted);font-size:12px}.badge{display:inline-flex;align-items:center;gap:5px;border-radius:999px;padding:3px 8px;background:var(--accent-soft);color:var(--good);font-size:11px;font-weight:650}.badge:before{content:"";width:6px;height:6px;border-radius:50%;background:currentColor}.badge.offline{background:var(--bad-soft);color:var(--bad)}.badge.leaving{background:var(--warn-soft);color:var(--warn)}.metrics{display:grid;grid-template-columns:repeat(3,1fr);gap:1px;border:1px solid var(--line);border-radius:6px;overflow:hidden;background:var(--line);margin-bottom:13px}.metric{min-width:0;padding:8px;background:var(--surface-2)}.metric strong{display:block;margin-top:2px;font-size:15px;font-variant-numeric:tabular-nums}.detail{display:grid;grid-template-columns:96px minmax(0,1fr);gap:7px 10px;padding:7px 0;border-top:1px solid var(--line)}.detail:first-of-type{border-top:0}.value{min-width:0;overflow-wrap:anywhere}.chips{display:flex;flex-wrap:wrap;gap:5px}.chip{max-width:100%;border:1px solid var(--line);border-radius:4px;background:var(--surface-2);padding:2px 6px;font-size:12px;overflow-wrap:anywhere}.muted,.empty-inline{color:var(--muted)}.progress-list{display:grid;gap:8px}.progress-row{font-size:12px}.progress-copy{display:flex;justify-content:space-between;gap:8px;margin-bottom:4px}.track{height:5px;border-radius:4px;background:var(--surface-2);overflow:hidden}.fill{height:100%;background:var(--accent);width:var(--progress)}.queue{display:grid;gap:10px}.priority{overflow:hidden}.priority-head{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:10px 12px;background:var(--surface-2);border-bottom:1px solid var(--line)}.priority-head h3{margin:0;text-transform:capitalize}.count{color:var(--muted);font-size:12px}.job{display:grid;grid-template-columns:minmax(180px,1.6fr) minmax(90px,.7fr) minmax(90px,.7fr) minmax(180px,1.3fr);gap:12px;padding:11px 12px;border-bottom:1px solid var(--line);align-items:start}.job:last-child{border-bottom:0}.job-name{font-weight:650;overflow-wrap:anywhere}.state{font-weight:600;text-transform:capitalize}.reason{color:var(--muted);overflow-wrap:anywhere}.reason.important{color:var(--ink)}.usage-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,300px),1fr));gap:12px}.chart-card{padding:13px}.chart-meta{display:flex;align-items:baseline;justify-content:space-between;gap:10px;margin-bottom:8px}.chart-meta strong{font-size:17px;font-variant-numeric:tabular-nums}.chart-wrap{height:110px}.chart{display:block;width:100%;height:100%;overflow:visible}.chart .grid{stroke:var(--line);stroke-width:1}.chart .bar{fill:var(--accent)}.chart text{fill:var(--muted);font:9px ui-sans-serif,system-ui}.chart-empty{display:flex;align-items:center;justify-content:center;height:100%;border:1px dashed var(--line);border-radius:5px;color:var(--muted);font-size:12px}.samples{display:none}.empty{border:1px dashed var(--line);border-radius:7px;padding:18px;color:var(--muted);background:rgba(255,255,255,.4)}
.detail .label{min-width:0;overflow-wrap:anywhere}
.detail-line{padding:7px 0;border-top:1px solid var(--line);overflow-wrap:anywhere}.badge{flex-shrink:0}
@media(max-width:720px){.shell{padding:15px}.topbar{margin-bottom:14px}.job{grid-template-columns:minmax(0,1fr) auto}.job .machine-cell,.job .reason{grid-column:1/-1}.detail{grid-template-columns:96px minmax(0,1fr)}.metrics{grid-template-columns:repeat(3,minmax(0,1fr))}.metric{padding:7px}.metric strong{font-size:13px}}
@media(max-width:390px){.topbar{display:block}.refresh-state{margin-top:8px}.metrics{grid-template-columns:1fr}.job{grid-template-columns:1fr}.job .state{grid-row:auto}.job .machine-cell,.job .reason{grid-column:auto}}
@media(prefers-color-scheme:dark){:root{color-scheme:dark;--bg:#101512;--surface:#171e1a;--surface-2:#202923;--ink:#e8efeb;--muted:#9caaa2;--line:#344139;--accent:#63c6a1;--accent-soft:#183e31;--good:#71d2ad;--warn:#edbd64;--warn-soft:#3c2e16;--bad:#f08d86;--bad-soft:#40211f;--shadow:none}.alert{border-color:#614c27;color:#f2d393}.alert.bad{border-color:#693634;color:#f4aaa5}.empty{background:rgba(23,30,26,.5)}}
</style>
</head>
<body>
<main id="status-root" class="shell">
  <header class="topbar">
    <div><div class="eyebrow">Your mycelium</div><h1>Mycelium</h1><p class="muted">{{.Header}}</p></div>
    <div class="refresh-state" data-refresh-state role="status" aria-live="polite"><span class="refresh-dot"></span><span data-refresh-copy>Live · every 5s</span></div>
  </header>

  {{with .Notices}}<div class="alerts" aria-label="Fleet notices">{{range .}}<div class="alert" role="status">{{.}}</div>{{end}}</div>{{end}}

  <section aria-labelledby="fleet-title">
    <div class="section-head"><h2 id="fleet-title">Hyphae</h2><p>{{len .Hyphas}} in your mycelium</p></div>
    {{with .PageHyphas}}<div class="fleet">
    {{range .}}<article class="card machine">
        <div class="card-head"><div class="identity"><h3>{{.ID}}</h3><div class="platform">{{if .GPU}}{{.GPU}}{{else}}platform unknown{{end}}</div></div><span class="badge">{{.Badge}}</span></div>
        <div class="value">{{.Summary}}</div>
        {{range .Details}}<div class="detail-line">{{.}}</div>{{end}}
      </article>
    {{end}}</div>{{else}}<div class="empty">No hyphae have joined your mycelium.</div>{{end}}
  </section>

  <section aria-labelledby="queue-title">
    <div class="section-head"><h2 id="queue-title">Queue</h2><p>{{.Detail}}</p></div>
    <div class="card priority">
    {{range .PageJobs}}<div class="job"><div><div class="job-name">{{.Name}}</div><div class="muted">{{.Project}}/{{.Class}}</div><code title="{{.ID}}">{{.ID}}</code></div><div class="state">{{.State}}</div><div class="machine-cell">{{if .Machine}}{{.Machine}}{{else}}Unassigned{{end}}</div><div class="reason{{if or .Reason .Finding}} important{{end}}">{{range .Lines}}<div>{{.}}</div>{{end}}</div></div>
    {{end}}{{range .Paused}}<div class="job"><div><div class="job-name">{{.Count}} paused</div><div class="muted">{{.Project}}</div></div><div class="state">paused</div><div class="machine-cell"></div><div class="reason">{{.Reason}}{{if .Next}}<div>next: {{.Next}}</div>{{end}}</div></div>
    {{end}}{{if not (or .Jobs .Paused)}}<div class="job"><span class="muted">No jobs yet.</span></div>{{end}}
    </div>
  </section>

  {{if or .Usage.Projects .Usage.Machines}}<section aria-labelledby="usage-title">
    <div class="section-head"><h2 id="usage-title">Last 7 days</h2><p>Observed usage samples</p></div>
    <div class="samples" aria-hidden="true">{{range .Usage.Daily}}<i data-day="{{.Date}}" data-project="{{.Project}}" data-machine="{{.Machine}}" data-gpu-hours="{{.GPUHours}}" data-busy-percent="{{with .BusyPercent}}{{.}}{{end}}"></i>{{end}}</div>
    <div class="usage-grid">
      {{range .Usage.Projects}}<article class="card chart-card" data-chart-kind="project" data-chart-name="{{.Name}}"><div class="chart-meta"><div><h3>{{.Name}}</h3><span class="muted">Project GPU time</span></div><strong>{{printf "%.1f" .GPUHours}}h</strong></div><div class="chart-wrap"><svg class="chart" viewBox="0 0 280 105" role="img" aria-label="Seven day usage for {{.Name}}"></svg></div></article>{{end}}
      {{range .Usage.Machines}}<article class="card chart-card" data-chart-kind="machine" data-chart-name="{{.Name}}"><div class="chart-meta"><div><h3>{{.Name}}</h3><span class="muted">Allocation occupancy</span></div><strong>{{printf "%.0f" .BusyPercent}}%</strong></div><div class="chart-wrap"><svg class="chart" viewBox="0 0 280 105" role="img" aria-label="Seven day usage for {{.Name}}"></svg></div></article>{{end}}
    </div>
  </section>{{end}}

  {{with .Footer}}<section aria-label="Queue"><p class="muted">{{range .}}<span>{{.}}</span><br>{{end}}</p></section>{{end}}
</main>
<script type="module">
(() => {
  const ns = "http://www.w3.org/2000/svg";
  function drawCharts(root) {
    const samples = [...root.querySelectorAll(".samples i")].map((el) => ({day:el.dataset.day,project:el.dataset.project,machine:el.dataset.machine,gpuHours:Number(el.dataset.gpuHours),busyPercent:Number(el.dataset.busyPercent)}));
    root.querySelectorAll("[data-chart-kind]").forEach((card) => {
      const kind = card.dataset.chartKind, name = card.dataset.chartName;
      const values = samples.filter((s) => s[kind] === name).slice(-7);
      const wrap = card.querySelector(".chart-wrap");
      if (!values.length) { wrap.innerHTML = '<div class="chart-empty">No samples for this period</div>'; return; }
      const metric = kind === "machine" ? "busyPercent" : "gpuHours";
      const ceiling = kind === "machine" ? 100 : Math.max(1, ...values.map((v) => v[metric]));
	      const svg = document.createElementNS(ns,"svg"); svg.setAttribute("class","chart"); svg.setAttribute("viewBox","0 0 280 105"); svg.setAttribute("role","img"); svg.setAttribute("aria-label",name + ", seven day " + (kind === "machine" ? "busy percent" : "GPU hours"));
      [15,45,75].forEach((y) => { const line=document.createElementNS(ns,"line"); line.setAttribute("class","grid"); line.setAttribute("x1","4"); line.setAttribute("x2","276"); line.setAttribute("y1",y); line.setAttribute("y2",y); svg.append(line); });
      const slot = 272 / values.length;
	      values.forEach((v,i) => { const h=Math.max(1,Math.min(78,(v[metric]/ceiling)*78)); const rect=document.createElementNS(ns,"rect"); rect.setAttribute("class","bar"); rect.setAttribute("x",String(5+i*slot)); rect.setAttribute("y",String(84-h)); rect.setAttribute("width",String(Math.max(5,slot-7))); rect.setAttribute("height",String(h)); rect.setAttribute("rx","2"); const title=document.createElementNS(ns,"title"); title.textContent=v.day + ": " + v[metric].toFixed(1) + (kind === "machine" ? "%" : " GPU-hours"); rect.append(title); svg.append(rect); const label=document.createElementNS(ns,"text"); label.setAttribute("x",String(5+i*slot+(slot-7)/2)); label.setAttribute("y","100"); label.setAttribute("text-anchor","middle"); const parsed=new Date(v.day); label.textContent=Number.isNaN(parsed.valueOf()) ? v.day : parsed.toLocaleDateString(undefined,{weekday:"short",timeZone:"UTC"}); svg.append(label); });
      wrap.replaceChildren(svg);
    });
  }
  drawCharts(document);
  let refreshing = false;
  async function refresh() {
    if (refreshing || document.hidden) return;
    refreshing = true;
    try {
      const response = await fetch(location.pathname + location.search, {cache:"no-store", credentials:"same-origin"});
	      if (!response.ok) throw new Error("HTTP " + response.status);
      const doc = new DOMParser().parseFromString(await response.text(), "text/html");
      const next = doc.querySelector("#status-root"), current = document.querySelector("#status-root");
      if (!next || !current) throw new Error("status fragment missing");
      current.replaceWith(next); drawCharts(document);
    } catch (error) {
      const state=document.querySelector("[data-refresh-state]"); if (state) { state.dataset.error="true"; const copy=state.querySelector("[data-refresh-copy]"); if (copy) copy.textContent="Refresh paused"; }
      console.warn("Mycelium status refresh failed", error);
    } finally { refreshing = false; }
  }
  window.setInterval(refresh, 5000);
})();
</script>
</body>
</html>`))

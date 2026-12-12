package api

import (
	"bytes"
	"html/template"
	"net/http"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// page is GET /: the status document as one self-contained HTML page (no
// scripts, fonts or other fetches). Query parameters select jobs the same
// way GET /api/status does.
func (s *server) page(w http.ResponseWriter, r *http.Request) {
	o, err := parseStatusQuery(r.URL.Query())
	if err == nil {
		o.sections = nil
	}
	var v contract.View
	if err == nil {
		v, err = s.statusView(r.Context())
	}
	if err != nil {
		fail(w, err)
		return
	}
	doc := s.document(v, o)
	var buf bytes.Buffer
	if err := pageTemplate.Execute(&buf, pageData{statusDoc: doc, Headline: doc.Detail}); err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'")
	_, _ = w.Write(buf.Bytes())
}

type pageData struct {
	statusDoc
	Headline string
}

func (p pageData) Sentence() string { s, _, _ := strings.Cut(p.Headline, "; next: "); return s }
func (p pageData) Next() string     { _, n, _ := strings.Cut(p.Headline, "; next: "); return n }
func (p pageData) Attention() bool  { return strings.HasPrefix(p.Headline, "attention") }

var pageTemplate = template.Must(template.New("status").Funcs(template.FuncMap{
	"when": func(t *time.Time) string {
		if t == nil || t.IsZero() {
			return ""
		}
		return t.UTC().Format("2006-01-02 15:04 UTC")
	},
	"ptr":   func(t time.Time) *time.Time { return &t },
	"hours": func(h float64) string { return strconv.FormatFloat(h, 'f', 2, 64) },
}).Parse(pageHTML))

const pageHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Mycelium</title>
<style>
:root{--bg:#fbfbf9;--fg:#1d1d1b;--muted:#6b6b66;--line:#e4e4df;--ok:#2f7d4f;--warn:#b5541b;--card:#fff}
@media (prefers-color-scheme:dark){:root{--bg:#151514;--fg:#ececea;--muted:#9a9a94;--line:#2c2c2a;--ok:#5cbf83;--warn:#f08a4b;--card:#1c1c1b}}
*{box-sizing:border-box}
body{margin:0;padding:24px 16px;background:var(--bg);color:var(--fg);font:15px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}
main{max-width:1100px;margin:0 auto}
h1{font-size:20px;margin:0 0 4px}
h2{font-size:13px;text-transform:uppercase;letter-spacing:.06em;color:var(--muted);margin:28px 0 8px}
.state{font-size:17px;margin:0}.state.ok{color:var(--ok)}.state.attention{color:var(--warn)}
.next{color:var(--muted);margin:2px 0 0}
.numbers{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:8px;margin-top:16px}
.numbers div{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:10px 12px}
.numbers b{display:block;font-size:20px;font-variant-numeric:tabular-nums}.numbers span{color:var(--muted);font-size:12px}
.scroll{overflow-x:auto}
table{border-collapse:collapse;width:100%;background:var(--card);border:1px solid var(--line);border-radius:8px}
th,td{text-align:left;padding:6px 10px;border-bottom:1px solid var(--line);vertical-align:top}
th{font-weight:600;font-size:12px;color:var(--muted)}tr:last-child td{border-bottom:0}
code{font:12px ui-monospace,SFMono-Regular,Menlo,monospace}
.muted{color:var(--muted)}
</style>
</head>
<body>
<main>
<h1>Mycelium{{with .Release}} <span class="muted">{{.}}</span>{{end}}</h1>
<p class="state {{if .Attention}}attention{{else}}ok{{end}}">{{.Sentence}}</p>
{{with .Next}}<p class="next">next: {{.}}</p>{{end}}
<div class="numbers">
<div><b>{{hours .Numbers.IdleWhileWaitingDefectSlotHours}}</b><span>slot-hours idle while work waited (defect)</span></div>
<div><b>{{hours .Numbers.IdleWhileWaitingLegitimateSlotHours}}</b><span>slot-hours idle under another owner's reason</span></div>
<div><b>{{.Numbers.UnreasonedPins}}</b><span>jobs pinned without a reason</span></div>
<div><b>{{hours .Numbers.GPUBusyShare}}</b><span>GPU busy share outside production</span></div>
</div>
{{if .Alerts}}<h2>Alerts</h2><div class="scroll"><table><tr><th>Alert</th><th>Owner</th><th>Since</th></tr>
{{range .Alerts}}<tr><td>{{.Text}}</td><td>{{.Owner}}</td><td>{{when (ptr .Since)}}</td></tr>{{end}}</table></div>{{end}}
<h2>Hyphae</h2>
{{if .Machines}}<div class="scroll"><table><tr><th>Machine</th><th>Kind</th><th>State</th><th>Running</th><th>Detail</th></tr>
{{range .Machines}}<tr><td>{{.ID}}</td><td><code>{{.Kind}}</code></td><td>{{.State}}</td><td>{{.Running}}</td><td>{{.Detail}}</td></tr>{{end}}</table></div>
{{else}}<p class="muted">No machines have joined.</p>{{end}}
{{define "wait"}}{{.Reason}}{{with .Next}}<br><span class="muted">next: {{.}}</span>{{end}}
{{range .PieceHolds}}<br>{{.Count}} × {{.Hold.Summary}}<br><span class="muted">next: {{.Hold.Next}}</span>{{end}}{{end}}
<h2>Jobs</h2>
{{if .Jobs}}<div class="scroll"><table><tr><th>Job</th><th>Project</th><th>State</th><th>Machine</th><th>Since</th><th>Reason</th></tr>
{{range .Jobs}}<tr><td>{{.Name}}<br><code class="muted">{{.ID}}</code></td><td>{{.Project}}</td><td>{{.State}}</td><td>{{.Machine}}</td><td>{{when .Since}}</td><td>{{template "wait" .}}</td></tr>{{end}}</table></div>
{{else}}<p class="muted">No current jobs.</p>{{end}}
{{if .Paused}}<h2>Paused</h2><div class="scroll"><table><tr><th>Job</th><th>Project</th><th>Reason</th></tr>
{{range .Paused}}<tr><td>{{.Name}}<br><code class="muted">{{.ID}}</code></td><td>{{.Project}}</td><td>{{template "wait" .}}</td></tr>{{end}}</table></div>{{end}}
<p class="muted">As of {{when (ptr .Now)}}.</p>
</main>
</body>
</html>
`

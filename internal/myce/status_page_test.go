package myce

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

// The page shows the default status document's own lines, so the page and
// `myce status` cannot disagree.
func TestStatusPageRendersCompactStatus(t *testing.T) {
	now := time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)
	since := now.Add(-90 * time.Second)
	free, total, ram := 6, 8, 21.5
	view := statusPageView{CompactStatus: CompactStatus{
		Now:        now,
		Counts:     map[string]int{"waiting": 1},
		HostStates: map[string]string{"host-a": "disabled by operator"},
		Hyphas:     []CompactHypha{{ID: "worker-a", GPU: "cuda", FreeMemoryGB: 38.5, Availability: "available", HostRAMGB: &ram, FreeCPU: &free, CPU: &total}},
		Jobs: []CompactJob{{ID: "job-1", Name: "index backlog", Project: "atlas", Class: "experiment", State: "queued", Since: &since,
			Reason: "atlas is ahead of its fair share; verso goes first", Next: "wait"}},
		Detail: compactStatusDetail,
	}, Usage: UsageReport{
		Projects: []ProjectUsage{{Name: "atlas", GPUHours: 9.5}},
		Machines: []UsageSummary{{Name: "worker-a", BusyPercent: 72, IdleHours: 2}},
		Daily: []DailyUsage{
			{Date: "2026-10-08", Project: "atlas", GPUHours: 2.25},
			{Date: "2026-10-08", Machine: "worker-a", BusyPercent: &[]float64{72}[0]},
		},
	}}

	var rendered bytes.Buffer
	if err := statusPage.Execute(&rendered, view.page()); err != nil {
		t.Fatal(err)
	}
	html := rendered.String()
	text := strings.Join(view.Lines(true), "\n")
	for _, want := range []string{
		"disabled by operator", "worker-a", "cuda", "38.5", "host RAM 21.5 GiB", "CPU 6/8 cores free",
		"index backlog", "atlas is ahead of its fair share; verso goes first", "next: wait", "waited 1m30s",
	} {
		if !strings.Contains(html, want) || !strings.Contains(text, want) {
			t.Errorf("page or text lacks %q", want)
		}
	}
	for _, want := range []string{`<svg class="chart"`, `data-project="atlas"`, `setInterval(refresh, 5000)`} {
		if !strings.Contains(html, want) {
			t.Errorf("rendered page does not contain %q", want)
		}
	}
	if strings.Contains(strings.ToLower(html), "authorization") || strings.Contains(strings.ToLower(html), "myce_token") {
		t.Error("refresh script must not read or send the fleet token")
	}

	q, c := fixture(t)
	m, _ := singleRouteOffer(t, q, spec("production"))
	for _, path := range []string{"/", "/?jobs=recent"} {
		if count := strings.Count(statusViewResponse(t, q, path), "left to start"); count != 1 {
			t.Errorf("%s rendered %d startup countdowns, want 1", path, count)
		}
	}

	takeOffLimits(t, q, m, "host")
	c.Advance(MaxProductionStartWindow - time.Second)
	if body := statusViewResponse(t, q, "/"); !strings.Contains(body, "paused for capacity") {
		t.Fatal("startup clock should pause while release is pending")
	}
	c.Advance(2 * time.Second)
	if body := statusViewResponse(t, q, "/"); !strings.Contains(body, "0s left to start") || strings.Contains(body, "paused for capacity") {
		t.Error("startup clock should resume after the release wait expires")
	}
}

// The usage page is the default page plus charts: same document and counts,
// and its refresh reloads the selected URL rather than the plain page.
func TestStatusPageUsageKeepsDocumentAndRefreshesItsURL(t *testing.T) {
	q, _ := fixture(t)
	submit(t, q, spec("experiment"))
	header := func(body string) string {
		start := strings.Index(body, "jobs: ")
		if start < 0 {
			t.Fatalf("page has no status header: %.400s", body)
		}
		return body[start : start+strings.Index(body[start:], "<")]
	}
	plain := statusViewResponse(t, q, "/")
	usage := statusViewResponse(t, q, "/?sections=usage")
	if header(usage) != header(plain) || !strings.Contains(header(plain), "1 current / 1 retained") {
		t.Errorf("usage page header %q, default page header %q", header(usage), header(plain))
	}
	if !strings.Contains(usage, "fetch(location.pathname + location.search") {
		t.Error("refresh must reload the selected page URL")
	}
}

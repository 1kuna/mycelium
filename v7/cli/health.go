package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func health(ctx context.Context, s stdio, args []string) error {
	f, auth := newFlags(s, "health")
	summary := f.Bool("summary", false, "group routine queue waits and show one example per group")
	asJSON := f.Bool("json", false, "print capacity actions and counts as JSON")
	project := f.String("project", "", "show portability opportunities for this project's jobs")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *summary && *asJSON {
		return errors.New("usage: myce health [--project PROJECT] [--json | --summary]")
	}
	c, err := auth.client()
	if err != nil {
		return err
	}
	var report contract.HealthReport
	path := "/api/health"
	if isSet(f, "project") {
		path += "?" + (url.Values{"project": {*project}}).Encode()
	}
	if err := c.Call(ctx, http.MethodGet, path, nil, &report); err != nil {
		return err
	}
	if isSet(f, "project") {
		if report.Project == "" || report.Project != *project {
			return errors.New("queue did not return project-scoped health")
		}
	} else {
		if report.IdleHoursScope == "" {
			report.IdleHoursScope = contract.IdleHoursCurrentPlan
		}
		addLocalProcesses(&report, auth.config, c.Queue())
	}
	if *asJSON {
		return printJSON(s.out, report)
	}
	return printHealth(s.out, report, *summary)
}

func addLocalProcesses(report *contract.HealthReport, config, queue string) {
	cfg, err := client.ReadInstalled(config)
	if err != nil || !slices.Contains(cfg.Roles, "worker") ||
		strings.TrimRight(cfg.Queue, "/") != strings.TrimRight(queue, "/") {
		return
	}
	for i := range report.Machines {
		m := &report.Machines[i]
		if m.ID != cfg.Host || !slices.ContainsFunc(m.Actions, func(a contract.HealthAction) bool { return a.Cause == contract.CapacityMemory }) {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(cfg.StateRoot, contract.LocalProcessSampleFile))
		var sample contract.LocalProcessSample
		if err == nil && json.Unmarshal(raw, &sample) == nil {
			// Idle samples are normally taken every five seconds. A sample
			// older than one minute is unsuitable for naming programs to close.
			if age := time.Since(sample.At); age >= 0 && age <= time.Minute {
				m.Processes = sample.Processes
			}
		}
		return
	}
}

func printRetryCauses(out io.Writer, event string, causes contract.WebhookRetries) {
	for _, code := range slices.Sorted(maps.Keys(causes)) {
		action := "check the receiver and its registration"
		switch code {
		case "receiver_not_registered":
			action = "register the project's receiver with myce notify set"
		case "receiver_destination_denied":
			action = "check the receiver address against the queue destination policy"
		case "receiver_unreachable":
			action = "check DNS, TLS and connectivity from the queue"
		case "receiver_http_409":
			action = "check the receiver's record for delivery_id and return 2xx for an already accepted event"
		case "webhook_payload_invalid":
			action = "report the invalid event with myce feedback"
		default:
			if strings.HasPrefix(code, "receiver_http_") {
				action = "check the receiver response and restore a 2xx acknowledgement"
			}
		}
		fmt.Fprintf(out, "  %d %s (%s) — %s.\n", causes[code], event, code, action)
	}
}

func printHealth(out io.Writer, report contract.HealthReport, summary bool) error {
	var text strings.Builder
	window := report.Now.Sub(report.From).Hours()
	if report.Project != "" {
		fmt.Fprintf(&text, "Jobs in project %s that machines could not take in the last %.0f h, by missing variant or restrictive placement. Fix the job; Mycelium places it.\n",
			report.Project, window)
		if len(report.Machines) == 0 {
			fmt.Fprintln(&text, "  No jobs blocked by missing variants or restrictive placement.")
		}
	} else {
		fmt.Fprintf(&text, "Capacity evidence for the last %.0f h, with current-plan idle estimates. Eligible jobs are counted individually and may share the same capacity.\n", window)
		fmt.Fprintln(&text, "Historical observations show spare room a waiting job could have used with a compatible variant or a relaxed pin. Historical idle and planner defect hours are unknown.")
	}
	_ = printPipelines(&text, report.Pipelines)
	if w := report.Webhooks; w != nil {
		fmt.Fprintf(&text, "Webhook delivery retrying after failure (%d submission, %d completion).\n",
			w.SubmissionRetrying, w.CompletionRetrying)
		printRetryCauses(&text, "submission", w.SubmissionCauses)
		printRetryCauses(&text, "completion", w.CompletionCauses)
	}
	if r := report.RecordRetention; r != nil {
		fmt.Fprintf(&text, "Record retention %s, %d families detached, %d jobs left to scan, %d families deferred",
			r.State, r.FamiliesDetached, r.UnscannedJobs, r.FamiliesDeferred)
		if r.ConversionUnverified {
			fmt.Fprint(&text, ", conversion history awaiting verification")
		}
		fmt.Fprintln(&text, ".")
	}
	if b := report.QueueBackup; b != nil {
		fmt.Fprintf(&text, "Queue backup %s", b.State)
		if !b.SnapshotAt.IsZero() {
			fmt.Fprintf(&text, ", last snapshot %s ago at sequence %d", max(0, report.Now.Sub(b.SnapshotAt)).Round(time.Second), b.Sequence)
		}
		if b.BytesWritten > 0 {
			fmt.Fprintf(&text, ", %d bytes written", b.BytesWritten)
		}
		if b.Reason != "" {
			fmt.Fprintf(&text, ", %s", b.Reason)
		}
		fmt.Fprintln(&text, ".")
	}
	if f := report.FileCopies; f != nil {
		fmt.Fprintf(&text, "File copies %s", f.State)
		if n := f.Counts; n != nil {
			fmt.Fprintf(&text, ", %d of %d files have only one durable copy (%d on the queue's disk, %s; %d on the NAS)",
				n.OneCopy, n.Files, n.QueueDiskOnly, contract.CapacityGiB(uint64(n.QueueDiskOnlyBytes)), n.NASOnly)
			for _, bad := range []struct {
				count int
				what  string
			}{{n.Unchecked, "found on the NAS are not checked yet"}, {n.WorkerOnly, "are only on a worker"}, {n.NoCopy, "have no good copy"}, {n.Unreadable, "can't be read on the queue's disk"}, {n.Unindexed, "found on the NAS await an index row"}} {
				if bad.count > 0 {
					fmt.Fprintf(&text, ", %d %s", bad.count, bad.what)
				}
			}
		}
		if !f.LastCopied.IsZero() {
			fmt.Fprintf(&text, ", last copied %s ago", max(0, report.Now.Sub(f.LastCopied)).Round(time.Second))
		}
		if f.Reason != "" {
			fmt.Fprintf(&text, ", %s", f.Reason)
		}
		fmt.Fprintln(&text, ".")
	}
	if w := report.OldestReady; w != nil {
		fmt.Fprintf(&text, "Oldest ready job %s has waited %s.\n", w.ID, report.Now.Sub(w.Since).Round(time.Second))
	}
	for _, o := range report.Openings {
		fmt.Fprintf(&text, "%s protected for %s (generation %d). %d of %d holders still charged.", o.ID, report.Now.Sub(o.Since).Round(time.Second), o.Generation, o.StillCharged, o.Holders)
		if o.LastFinish != nil {
			fmt.Fprintf(&text, " Most recent holder completion %s ago.", report.Now.Sub(*o.LastFinish).Round(time.Second))
		}
		fmt.Fprintln(&text)
	}
	printHealthWaits(&text, report.Waiting, summary)
	for _, m := range report.Machines {
		if report.Project == "" {
			fmt.Fprintf(&text, "\n%s  current-plan idle device or CPU pool hours %.2f defect / %.2f opportunity / %.2f legitimate\n",
				m.ID, m.Idle.Defect, m.Idle.Opportunity, m.Idle.Legitimate)
			if len(m.IdleObserved) == 0 {
				fmt.Fprintln(&text, "  Historical spare-room observations unavailable.")
			}
			for _, slot := range m.IdleObserved {
				fmt.Fprintf(&text, "  %s had spare room, but a missing variant or restrictive pin blocked placement. Last observed %s ago.\n",
					slot.Slot, max(0, report.Now.Sub(slot.Last)).Round(time.Second))
			}
		} else {
			fmt.Fprintf(&text, "\n%s  %.2f idle device or CPU pool hours these gaps kept you from\n", m.ID, m.Idle.Opportunity)
		}
		for _, d := range m.Devices {
			printDeviceFit(&text, d)
		}
		for _, state := range []string{contract.EnvironmentPending, contract.EnvironmentBuilding, contract.EnvironmentReady, contract.EnvironmentFailed} {
			if n := m.Environments[state]; n > 0 {
				fmt.Fprintf(&text, "  Environment %s for %d waiting %s.\n", state, n, plural(n, "job"))
			}
		}
		for _, a := range m.Actions {
			if a.Requests > 0 {
				fmt.Fprintf(&text, "  %s. Could have cleared the disk check for %d refused %s.\n", a.Action, a.Requests, plural(a.Requests, "request"))
			} else {
				fmt.Fprintf(&text, "  %s. Could admit %d waiting %s.\n", a.Action, a.Jobs, plural(a.Jobs, "job"))
			}
		}
		if len(m.Actions) == 0 {
			fmt.Fprintln(&text, "  No single capacity change would admit a waiting job here.")
		}
		for _, cause := range slices.Sorted(maps.Keys(m.Missed)) {
			fmt.Fprintf(&text, "  %d %s blocked by %s in this window.\n", m.Missed[cause], plural(m.Missed[cause], "job"), strings.ReplaceAll(cause, "_", " "))
			if jobs := m.BlockedJobs[cause]; len(jobs) > 0 {
				fmt.Fprintf(&text, "    %s\n", strings.Join(jobs, ", "))
			}
		}
		for _, stage := range slices.Sorted(maps.Keys(m.Refusals)) {
			fmt.Fprintf(&text, "  %d storage-floor refusals at %s in this window.\n", m.Refusals[stage], stage)
		}
		for _, reason := range slices.Sorted(maps.Keys(m.LaunchRefusals)) {
			n := m.LaunchRefusals[reason]
			fmt.Fprintf(&text, "  %d launch %s in this window (%s).\n", n, plural(n, "refusal"), reason)
		}
		if len(m.Processes) > 0 {
			fmt.Fprintln(&text, "  Review the local programs using the most resident memory before closing any:")
			for _, p := range m.Processes {
				fmt.Fprintf(&text, "    %s  %.2f GiB\n", p.Name, float64(p.Bytes)/(1<<30))
			}
		}
	}
	_, err := io.WriteString(out, text.String())
	return err
}

// Group only routine queue-owned waits. Keep repairs, mixed fan-outs and
// distinct placement advice individually actionable, in their original order.
func printHealthWaits(out io.Writer, waiting []contract.WaitState, summary bool) {
	if !summary {
		for _, w := range waiting {
			fmt.Fprintln(out, waitLine(w))
		}
		return
	}
	type group struct {
		code, scope, priority, detail, next, advice string
		pieces                                      int
	}
	first := make(map[group]int)
	counts := make([]int, len(waiting))
	for i, w := range waiting {
		counts[i] = 1
		if w.State != contract.StateQueued || w.Next != "" {
			continue
		}
		h := w.Hold
		pieces := 0
		if h == nil && len(w.PieceHolds) == 1 {
			h, pieces = &w.PieceHolds[0].Hold, w.PieceHolds[0].Count
		} else if len(w.PieceHolds) != 0 {
			continue
		}
		if h == nil || h.Owner != contract.OwnerMycelium || (h.Code != contract.ReasonUpstream && h.Code != contract.ReasonWaitingForRoom) {
			continue
		}
		key := group{h.Code, h.Scope, w.Priority, h.Detail, h.Next, strings.Join(w.VariantAdvice, " "), pieces}
		if h.Code == contract.ReasonUpstream {
			key.detail = "" // producer IDs differ
		}
		if index, ok := first[key]; ok {
			counts[index]++
			counts[i] = 0
		} else {
			first[key] = i
		}
	}
	for i, n := range counts {
		if n == 0 {
			continue
		}
		if n > 1 {
			fmt.Fprintf(out, "%d jobs, example ", n)
		}
		fmt.Fprintln(out, waitLine(waiting[i]))
	}
}

func printDeviceFit(out io.Writer, d contract.DeviceFit) {
	switch {
	case d.Job != "":
		fmt.Fprintf(out, "  %s can take %s now.\n", d.Slot, d.Job)
	case len(d.Obstacles) == 0:
		fmt.Fprintf(out, "  %s has no waiting work for its backend.\n", d.Slot)
	default:
		fmt.Fprintf(out, "  %s has no feasible waiting job.\n", d.Slot)
	}
	for _, o := range d.Obstacles {
		fmt.Fprintf(out, "    %s for %s (%s).\n", strings.ReplaceAll(o.Kind, "_", " "), o.Job, o.Detail)
	}
	if d.Change != nil {
		fmt.Fprintf(out, "    %s to admit %s.\n", d.Change.Description(), d.Change.Job)
	} else if len(d.Obstacles) > 0 && d.Job == "" {
		fmt.Fprintln(out, "    No single change was verified to admit work here.")
	}
}

func plural(n int, noun string) string {
	if n == 1 {
		return noun
	}
	return noun + "s"
}

func printPipelines(w io.Writer, rows []contract.PipelineStageStatus) error {
	for _, row := range rows {
		if _, err := fmt.Fprintf(w, "pipeline %s/%s · %d ready, %d blocked, %d active · %d loaded, %d starting, %d draining · %.0f items/min\n",
			row.Pipeline, row.Stage, row.Ready, row.Blocked, row.Active, row.Workers, row.Starting, row.Draining, row.PerMinute); err != nil {
			return err
		}
	}
	return nil
}

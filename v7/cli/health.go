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
	since := f.Duration("since", contract.HealthWindow, "length of the period to report, such as 72h (records are kept for 168h)")
	until := f.String("until", "", "end of the period in RFC 3339, such as 2026-12-22T16:20:00-05:00 (default now)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *summary && *asJSON {
		return errors.New("usage: myce health [--project PROJECT] [--since DURATION] [--until TIME] [--json | --summary]")
	}
	c, err := auth.client()
	if err != nil {
		return err
	}
	var report contract.HealthReport
	query := url.Values{"since": {since.String()}}
	if isSet(f, "project") {
		query.Set("project", *project)
	}
	if *until != "" {
		query.Set("until", *until)
	}
	if err := c.Call(ctx, http.MethodGet, "/api/health?"+query.Encode(), nil, &report); err != nil {
		return err
	}
	if isSet(f, "project") {
		if report.Project == "" || report.Project != *project {
			return errors.New("queue did not return project-scoped health")
		}
	} else {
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
	if summary && report.LastTwoDays != nil {
		h := report.LastTwoDays
		fmt.Fprintf(&text, "24 hours ending %s | previous 24 hours\n", report.Through.Local().Format("Jan 2, 3:04 PM MST"))
		fmt.Fprintf(&text, "Worked first try — %s | %s\n", firstTryText(h.Latest), firstTryText(h.Previous))
		fmt.Fprintf(&text, "Metered CPU time tied to one OS or computer — %s | %s\n", cpuPlacementText(h.Latest), cpuPlacementText(h.Previous))
		fmt.Fprintf(&text, "Wait for jobs running up to %d seconds — %s | %s\n\n", contract.ShortJobSeconds, shortWaitText(h.Latest), shortWaitText(h.Previous))
	}
	window := report.Through.Sub(report.From)
	length := window.String()
	if window%time.Hour == 0 {
		length = fmt.Sprintf("%d h", window/time.Hour)
	} else if window%time.Minute == 0 {
		length = strings.TrimSuffix(length, "0s")
	}
	period := "the last " + length
	if report.Through.Before(report.Now) {
		period = "the " + length + " to " + report.Through.Format(time.RFC3339)
	}
	if report.Project != "" {
		fmt.Fprintf(&text, "Jobs in project %s that machines could not take in %s, by missing variant or restrictive placement. Fix the job; Mycelium places it.\n",
			report.Project, period)
		if len(report.Machines) == 0 {
			fmt.Fprintln(&text, "  No jobs blocked by missing variants or restrictive placement.")
		}
	} else {
		fmt.Fprintf(&text, "Capacity evidence for %s. Eligible jobs are counted individually and may share the same capacity.\n", period)
		fmt.Fprintln(&text, "Idle hours count a CPU pool with a free core, or an unused device, while ready work waited. Each hour has one reason: the one nearest to being solved.")
	}
	if !summary || report.LastTwoDays == nil {
		printReliability(&text, report.Reliability)
	}
	_ = printPipelines(&text, report.Pipelines)
	if failure := report.AlertFailure; failure != nil {
		action := "Retrying automatically."
		if failure.Paused {
			action = "Paused. Fix the destination, then run myce queue alerts test again."
		}
		fmt.Fprintf(&text, "Machine alert delivery has failed with %s for %s. %s\n", failure.Reason, report.Now.Sub(failure.Since).Round(time.Second), action)
	}
	if report.HookRetrying {
		fmt.Fprintln(&text, "Health hook failed. Retrying automatically. Check the queue log.")
	}
	if w := report.Webhooks; w != nil {
		fmt.Fprintf(&text, "Webhook delivery retrying after failure (%d submission, %d completion).\n",
			w.SubmissionRetrying, w.CompletionRetrying)
		printRetryCauses(&text, "submission", w.SubmissionCauses)
		printRetryCauses(&text, "completion", w.CompletionCauses)
	}
	if r := report.RecordRetention; r != nil {
		fmt.Fprintf(&text, "Record retention %s, %d families detached, %d families deferred",
			r.State, r.FamiliesDetached, r.FamiliesDeferred)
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
		if f.OneCopyDecisions > 0 {
			fmt.Fprintf(&text, ", %d submissions or results went ahead with one copy since the queue started, the last %s ago",
				f.OneCopyDecisions, max(0, report.Now.Sub(f.LastOneCopyDecision)).Round(time.Second))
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
			fmt.Fprintf(&text, "\n%s\n", m.ID)
			if m.MachineCare != "" && m.MachineCare != "current" {
				fmt.Fprintf(&text, "  Machine care: %s\n", m.MachineCare)
			}
			if m.Down {
				seen := "since the queue started"
				if !m.LastSeen.IsZero() {
					seen = "for " + max(0, report.Now.Sub(m.LastSeen)).Round(time.Second).String()
				}
				fmt.Fprintf(&text, "  DOWN: its worker has not checked in %s. The worker starts again by itself while the computer is on; its own log says what it is waiting for (journalctl --user -u myce-worker on Linux, ~/.local/share/mycelium/worker/service.log on a Mac).\n", seen)
			}
			for _, hold := range m.UnconfirmedReleases {
				fmt.Fprintf(&text, "  Release unconfirmed for attempt %s/%d on %s after %s. Check this worker's log for custody or check-in errors.\n",
					hold.Ref.Job, hold.Ref.Attempt, strings.Join(hold.Devices, ", "), report.Now.Sub(hold.Since).Round(time.Second))
			}
			for _, hold := range m.DiskCleanup {
				fmt.Fprintf(&text, "  Disk cleanup pending for attempt %s/%d. %s %s\n", hold.Ref.Job, hold.Ref.Attempt, hold.Reason, hold.Next)
			}
			if l := m.Leftover; l != nil {
				fmt.Fprintf(&text, "  Clearing a stopped environment setup: %s.", l.Cause.Reason)
				if l.Next != "" {
					fmt.Fprintf(&text, " %s", l.Next)
				} else {
					fmt.Fprint(&text, " It keeps only its own folder and memory, and the worker takes other work meanwhile.")
				}
				fmt.Fprintln(&text)
			}
			if m.OOMD != "" {
				fmt.Fprintf(&text, "  %s\n  This line goes when the worker next starts.\n", contract.OOMDAdvice(m.OOMD))
			}
			for rows := m.IdleBy; len(rows) > 0; {
				slot, hours, n := rows[0].Slot, 0.0, 0
				var why []string
				for ; n < len(rows) && rows[n].Slot == slot; n++ {
					hours += rows[n].Hours
					why = append(why, fmt.Sprintf("%s %.1f", strings.ReplaceAll(rows[n].Reason, "_", " "), rows[n].Hours))
				}
				fmt.Fprintf(&text, "  %s idle %.1f h beside waiting work: %s.\n", slot, hours, strings.Join(why, ", "))
				rows = rows[n:]
			}
		} else {
			fmt.Fprintf(&text, "\n%s  %.2f idle device or CPU pool hours these gaps kept you from\n", m.ID, m.Opportunity)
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

func firstTryText(d *contract.HealthDay) string {
	if d == nil || d.Finished == 0 {
		return "no finished-job data"
	}
	return fmt.Sprintf("%.1f%% (%d/%d), %d interrupted or delayed by Mycelium, %d command failures, %d unknown",
		100*float64(d.FirstTry)/float64(d.Finished), d.FirstTry, d.Finished, d.Interrupted, d.CommandFailed, d.Unknown)
}

func cpuPlacementText(d *contract.HealthDay) string {
	if d == nil || d.CPUHours <= 0 {
		return "no metered CPU time"
	}
	return fmt.Sprintf("%.1f%% (%.1f h one OS, %.1f h one computer, %.1f h total)",
		100*(d.OneOSHours+d.OneHostHours)/d.CPUHours, d.OneOSHours, d.OneHostHours, d.CPUHours)
}

func shortWaitText(d *contract.HealthDay) string {
	if d == nil {
		return "no retained timing data"
	}
	if d.ShortJobs == 0 {
		return fmt.Sprintf("no short jobs measured, %d missing timing", d.MissingTiming)
	}
	return fmt.Sprintf("%.2f s median, %.2f s 90th percentile (%d measured, %d missing timing)",
		*d.MedianSeconds, *d.P90Seconds, d.ShortJobs, d.MissingTiming)
}

func printReliability(out io.Writer, r *contract.Reliability) {
	if r == nil || r.Ran == 0 {
		return
	}
	fmt.Fprintf(out, "Mycelium delayed or broke %d of %d jobs with an attempt that ended (%.1f%%). For %d of those jobs, the command had already started.\n",
		r.Affected, r.Ran, 100*float64(r.Affected)/float64(r.Ran), r.Interrupted)
	for _, t := range r.Faults {
		fmt.Fprintf(out, "  %s: %d %s, %d %s, %.1f h.\n", strings.ReplaceAll(t.Cause, "_", " "),
			t.Jobs, plural(t.Jobs, "job"), t.Attempts, plural(t.Attempts, "attempt"), t.Hours)
	}
	if y := r.Yields; y != nil {
		fmt.Fprintf(out, "Policy stops, not faults: %d %s gave up a scarce machine in %d %s, %.1f h.\n",
			y.Jobs, plural(y.Jobs, "job"), y.Attempts, plural(y.Attempts, "stop"), y.Hours)
	}
}

// Group only routine queue-owned waits. Keep repairs, mixed fan-outs and
// distinct placement advice individually actionable, in their original order.
func printHealthWaits(out io.Writer, waiting []contract.WaitState, summary bool) {
	if !summary {
		for _, w := range waiting {
			fmt.Fprintln(out, detailedWait(w))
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
		fmt.Fprintln(out, detailedWait(waiting[i]))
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

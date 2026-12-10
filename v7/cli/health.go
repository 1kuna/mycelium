package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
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
	asJSON := f.Bool("json", false, "print capacity actions and counts as JSON")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("usage: myce health [--json]")
	}
	c, err := auth.client()
	if err != nil {
		return err
	}
	var report contract.HealthReport
	if err := c.Call(ctx, http.MethodGet, "/api/health", nil, &report); err != nil {
		return err
	}
	addLocalProcesses(&report, auth.config, c.Queue())
	if *asJSON {
		return printJSON(s.out, report)
	}
	return printHealth(s.out, report)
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

func printHealth(out io.Writer, report contract.HealthReport) error {
	var text strings.Builder
	if err := printPipelines(&text, report.Pipelines); err != nil {
		return err
	}
	fmt.Fprintf(&text, "Capacity evidence for the last %.0f h. Eligible jobs are counted individually and may share the same capacity.\n",
		report.Now.Sub(report.From).Hours())
	if w := report.Webhooks; w != nil {
		fmt.Fprintf(&text, "Webhook delivery retrying after failure (%d submission, %d completion).\n",
			w.SubmissionRetrying, w.CompletionRetrying)
	}
	for _, m := range report.Machines {
		fmt.Fprintf(&text, "\n%s  idle slot-hours %.2f defect / %.2f opportunity / %.2f legitimate\n",
			m.ID, m.Idle.Defect, m.Idle.Opportunity, m.Idle.Legitimate)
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
			fmt.Fprintln(&text, "  No action identified for current waiting jobs.")
		}
		for _, cause := range slices.Sorted(maps.Keys(m.Missed)) {
			fmt.Fprintf(&text, "  %d %s blocked by %s in this window.\n", m.Missed[cause], plural(m.Missed[cause], "job"), strings.ReplaceAll(cause, "_", " "))
		}
		for _, stage := range slices.Sorted(maps.Keys(m.Refusals)) {
			fmt.Fprintf(&text, "  %d storage-floor refusals at %s in this window.\n", m.Refusals[stage], stage)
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

func plural(n int, noun string) string {
	if n == 1 {
		return noun
	}
	return noun + "s"
}

func printPipelines(out io.Writer, stages []contract.PipelineStageStatus) error {
	for _, s := range stages {
		if _, err := fmt.Fprintf(out, "Pipeline %s / %s  %d ready, %d blocked, %d active, %d accepted, %d failed  |  %d workers, %d starting, %d draining  |  %.0f tasks/min\n",
			s.Pipeline, s.Stage, s.Ready, s.Blocked, s.Active, s.Accepted, s.Failed, s.Workers, s.Starting, s.Draining, s.PerMinute); err != nil {
			return err
		}
	}
	return nil
}

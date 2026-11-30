package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"mycelium/internal/myce"
)

func ParseDuration(s string) (time.Duration, error) {
	if strings.HasSuffix(s, "d") {
		days, e := strconv.ParseFloat(strings.TrimSuffix(s, "d"), 64)
		if e != nil || math.IsNaN(days) || math.IsInf(days, 0) || days <= 0 || days > float64(math.MaxInt64)/float64(24*time.Hour) {
			return 0, fmt.Errorf("since must be a positive representable duration")
		}
		return time.Duration(days * float64(24*time.Hour)), nil
	}
	d, e := time.ParseDuration(s)
	if e != nil || d <= 0 {
		return 0, fmt.Errorf("since must be a positive duration")
	}
	return d, nil
}
func printUsage(w io.Writer, r myce.UsageReport, by string) error {
	if by != "project" && by != "machine" {
		return fmt.Errorf("by must be project or machine")
	}
	fmt.Fprintf(w, "GPU usage %s to %s (observed online time)\n", r.Since.Format(time.RFC3339), r.Until.Format(time.RFC3339))
	if by == "project" {
		for _, p := range r.Projects {
			fmt.Fprintf(w, "project %s: %.3f GPU-hours; %.3f pinned hours\n", p.Name, p.GPUHours, p.PinnedHours)
		}
	}
	// Machine occupancy is always shown: it answers whether pooling fills idle time.
	for _, m := range r.Machines {
		fmt.Fprintf(w, "machine %s: %.3f GPU-hours; %.1f%% allocation occupancy; %.3f idle hours; %.3f pinned hours\n", m.Name, m.GPUHours, m.BusyPercent, m.IdleHours, m.PinnedHours)
		if by == "machine" {
			for _, card := range r.Cards {
				if card.Machine == m.Name {
					fmt.Fprintf(w, "  card %s: %.3f GPU-hours; %.1f%% allocation occupancy; %.3f idle hours; %.3f pinned hours\n", card.Device, card.GPUHours, card.BusyPercent, card.IdleHours, card.PinnedHours)
				}
			}
		}
	}
	if len(r.Machines) == 0 {
		fmt.Fprintln(w, "No observed usage yet.")
	}
	fmt.Fprintf(w, "Preemptions: %d\n", len(r.Preemptions))
	for _, p := range r.Preemptions {
		fmt.Fprintf(w, "%s %s/%s stopped for %s\n", p.At.Format(time.RFC3339), p.Project, p.Job, p.For)
	}
	for _, s := range r.ProductionStarts {
		fmt.Fprintf(w, "production %s: %.3fs time-to-start at %s\n", s.Job, s.Seconds, s.At.Format(time.RFC3339))
	}
	return nil
}

func (a CLI) usage(ctx context.Context, args []string) error {
	f, auth := a.flags("usage")
	since := f.String("since", "7d", "lookback, up to 90d")
	by := f.String("by", "project", "group by project or machine")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *by != "project" && *by != "machine" {
		return errors.New("usage: myce usage [--since DURATION] [--by project|machine]")
	}
	window, err := ParseDuration(*since)
	if err != nil {
		return err
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	var report myce.UsageReport
	if err := c.Call(ctx, http.MethodGet, "/api/usage?since="+window.String(), nil, &report); err != nil {
		return err
	}
	return printUsage(a.Out, report, *by)
}

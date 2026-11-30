package cli

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"mycelium/internal/myce"
)

func (a CLI) efficiency(ctx context.Context, args []string) error {
	f, auth := a.flags("efficiency")
	project := f.String("project", "", "show one project's waits and advice")
	asJSON := f.Bool("json", false, "write JSON")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("usage: myce efficiency [--project PROJECT] [--json]")
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	var report *myce.EfficiencyReport
	if err := c.Call(ctx, http.MethodGet, "/api/efficiency", nil, &report); err != nil {
		return err
	}
	if *asJSON {
		return json.NewEncoder(a.Out).Encode(report)
	}
	if report == nil {
		return a.lines([]string{"efficiency: unknown (awaiting maintenance observation)"})
	}
	if *project != "" {
		return a.lines(report.ProjectLines(*project))
	}
	return a.lines(report.Lines())
}

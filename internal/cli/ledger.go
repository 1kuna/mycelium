package cli

import (
	"context"
	"encoding/json"
	"errors"
)

func (a CLI) ledger(ctx context.Context, args []string) error {
	f, auth := a.flags("ledger")
	after := f.Int("after", 0, "ledger sequence cursor")
	high := f.Int("high-water", -1, "ledger snapshot high water (-1 starts another snapshot)")
	limit := f.Int("limit", 100, "ledger page size (1..256)")
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return errors.New("usage: myce ledger JOB_ID [--after N] [--high-water N] [--limit N]")
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	page, err := c.JobLedger(ctx, f.Arg(0), *after, *high, *limit)
	if err != nil {
		return err
	}
	return json.NewEncoder(a.Out).Encode(page)
}

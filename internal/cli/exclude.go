package cli

import (
	"context"
	"encoding/json"
	"errors"

	"mycelium/internal/myce"
)

func (a CLI) exclude(ctx context.Context, args []string) error {
	usage := errors.New("usage: myce exclude add SELECTOR [--reason TEXT] [--by OPERATOR] | remove SELECTOR [--by OPERATOR] | list [--config PATH]")
	if len(args) == 0 || args[0] != "add" && args[0] != "remove" && args[0] != "list" {
		return usage
	}
	f, authority := a.flags("exclude " + args[0])
	var reason, by string
	if args[0] == "add" {
		f.StringVar(&reason, "reason", "", "operator reason for withholding capacity")
	}
	if args[0] != "list" {
		f.StringVar(&by, "by", "", "operator attribution (defaults to current OS username)")
	}
	if err := ParseFlags(f, args[1:]); err != nil {
		return err
	}
	if args[0] == "list" && f.NArg() != 0 || args[0] != "list" && f.NArg() != 1 {
		return usage
	}
	authority.Owner = args[0] != "list"
	c, err := a.connect(*authority)
	if err != nil {
		return err
	}
	defer c.close()
	if args[0] == "list" {
		records, err := c.ActiveExclusions(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(a.Out).Encode(records)
	}
	record, err := c.UpdateExclusion(ctx, myce.ComponentExclusionRequest{
		Action: args[0], Selector: f.Arg(0), Reason: reason, SetBy: by,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(a.Out).Encode(record)
}

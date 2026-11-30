package cli

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os/user"
	"time"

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
		var records []myce.ComponentExclusion
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := c.Call(readCtx, "GET", "/api/exclusions", nil, &records); err != nil {
			return err
		}
		active := []myce.ComponentExclusion{}
		for _, p := range records {
			if p.Active {
				active = append(active, p)
			}
		}
		return json.NewEncoder(a.Out).Encode(active)
	}
	if by == "" {
		u, err := user.Current()
		if err != nil {
			return err
		}
		by = u.Username
	}
	var p myce.ComponentExclusion
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = c.Call(readCtx, "GET", "/api/exclusions/resolve?selector="+url.QueryEscape(f.Arg(0)), nil, &p)
	cancel()
	if err != nil {
		return err
	}
	r := myce.ComponentExclusionRequest{Action: args[0], Selector: p.Selector, Reason: reason, SetBy: by, IfRevision: &p.Revision}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := c.Call(writeCtx, "POST", "/api/exclusions", r, &p); err != nil {
		return err
	}
	return json.NewEncoder(a.Out).Encode(p)
}

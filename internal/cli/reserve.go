package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"net/url"
	"time"

	"mycelium/internal/myce"
)

func (a CLI) reserve(ctx context.Context, args []string) error {
	usage := errors.New("usage: myce reserve add SELECTOR --job ID --owner OWNER --reason TEXT [--whole-host] [--id ID] [--max-lifetime 2h] | list [--history] [--id ID] | release ID --if-revision N --reason TEXT")
	if len(args) == 0 || args[0] != "add" && args[0] != "list" && args[0] != "release" {
		return usage
	}
	f, authority := a.flags("reserve " + args[0])
	var id, job, owner, reason string
	var history, wholeHost bool
	var revision uint64
	var lifetime time.Duration
	switch args[0] {
	case "add":
		f.StringVar(&id, "id", "", "reservation identity (generated if omitted)")
		f.StringVar(&job, "job", "", "existing validation job/check ID")
		f.StringVar(&owner, "owner", "", "operator attribution")
		f.DurationVar(&lifetime, "max-lifetime", myce.DefaultReservationLifetime, "lost-binding backstop; live work retains the fence")
		f.BoolVar(&wholeHost, "whole-host", false, "isolate the whole host (explain in --reason)")
	case "list":
		f.StringVar(&id, "id", "", "include released records for this ID")
		f.BoolVar(&history, "history", false, "include released reservations")
	case "release":
		f.Uint64Var(&revision, "if-revision", 0, "release only this observed reservation revision")
	}
	if args[0] != "list" {
		f.StringVar(&reason, "reason", "", "reason for reserving or conditionally releasing")
	}
	if err := ParseFlags(f, args[1:]); err != nil {
		return err
	}
	if args[0] == "list" && f.NArg() != 0 || args[0] != "list" && f.NArg() != 1 {
		return usage
	}
	if args[0] == "add" && (job == "" || owner == "" || reason == "") || args[0] == "release" && (revision == 0 || reason == "") {
		return usage
	}
	if args[0] == "list" {
		var emptyID bool
		f.Visit(func(v *flag.Flag) { emptyID = emptyID || v.Name == "id" && id == "" })
		if emptyID {
			return usage
		}
	}
	authority.Owner = args[0] != "list"
	c, err := a.connect(*authority)
	if err != nil {
		return err
	}
	defer c.close()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if args[0] == "list" {
		records, err := c.ListValidationReservations(ctx, history, id)
		if err != nil {
			return err
		}
		return json.NewEncoder(a.Out).Encode(records)
	}
	var record myce.Reservation
	if args[0] == "add" {
		record, err = c.AddValidationReservation(ctx, myce.ReservationOptions{
			ID: id, Selector: f.Arg(0), Owner: owner, Reason: reason, MaxLifetime: lifetime.String(),
		}, job, wholeHost)
	} else {
		err = c.Call(ctx, "POST", "/api/reservations/"+url.PathEscape(f.Arg(0))+"/release", map[string]any{"if_revision": revision, "reason": reason}, &record)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(a.Out).Encode(record)
}

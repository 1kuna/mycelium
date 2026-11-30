package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"slices"
	"time"

	"mycelium/internal/myce"
)

var ErrReservationResponseInvalid = errors.New("reservation_response_invalid")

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
		path := "/api/reservations"
		query := url.Values{}
		unreleasedOnly := !history && id == ""
		if unreleasedOnly {
			query.Set("view", "unreleased")
		}
		if id != "" {
			query.Set("id", id)
		}
		if len(query) != 0 {
			path += "?" + query.Encode()
		}
		var records []myce.Reservation
		if err := c.Call(ctx, "GET", path, nil, &records); err != nil {
			return err
		}
		// The previous queue ignores the filters and returns the same array.
		records = slices.DeleteFunc(records, func(r myce.Reservation) bool {
			return unreleasedOnly && r.ReleasedAt != nil || id != "" && r.ID != id
		})
		return json.NewEncoder(a.Out).Encode(records)
	}
	var record myce.Reservation
	if args[0] == "add" {
		bound, err := c.GetJob(ctx, job)
		if err != nil {
			return err
		}
		selector, err := myce.ValidationReservationSelector(f.Arg(0), bound.Spec, wholeHost)
		if err != nil {
			return err
		}
		if id == "" {
			id = myce.ID()
		}
		request := myce.ReservationRequest{ReservationOptions: myce.ReservationOptions{ID: id, Selector: selector, Owner: owner, Reason: reason, MaxLifetime: lifetime.String()}, Job: job}
		if err := c.Call(ctx, "POST", "/api/reservations", request, &record); err != nil {
			var api *myce.HTTPError
			if errors.As(err, &api) {
				return err
			}
			return fmt.Errorf("%w: reservation add was not confirmed: %v", ErrReservationResponseInvalid, err)
		}
		if record.ID != request.ID || record.Selector == "" || record.Job != bound.ID || record.Revision < 1 || record.State == "" {
			return fmt.Errorf("%w: queue did not return the persisted reservation for this binding", ErrReservationResponseInvalid)
		}
	} else {
		err = c.Call(ctx, "POST", "/api/reservations/"+url.PathEscape(f.Arg(0))+"/release", map[string]any{"if_revision": revision, "reason": reason}, &record)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(a.Out).Encode(record)
}

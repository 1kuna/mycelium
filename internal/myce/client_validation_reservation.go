package myce

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
)

var ErrReservationResponseInvalid = errors.New("reservation_response_invalid")

func (c Client) ListValidationReservations(ctx context.Context, history bool, id string) ([]Reservation, error) {
	query := url.Values{}
	unreleased := !history && id == ""
	if unreleased {
		query.Set("view", "unreleased")
	}
	if id != "" {
		query.Set("id", id)
	}
	path := "/api/reservations"
	if len(query) != 0 {
		path += "?" + query.Encode()
	}
	var records []Reservation
	err := c.Call(ctx, http.MethodGet, path, nil, &records)
	// Some supported queue versions ignore filters.
	return slices.DeleteFunc(records, func(r Reservation) bool {
		return unreleased && r.ReleasedAt != nil || id != "" && r.ID != id
	}), err
}

func (c Client) AddValidationReservation(ctx context.Context, options ReservationOptions, job string, wholeHost bool) (Reservation, error) {
	var record Reservation
	bound, err := c.GetJob(ctx, job)
	if err != nil {
		return record, err
	}
	selector, err := ValidationReservationSelector(options.Selector, bound.Spec, wholeHost)
	if err != nil {
		return record, err
	}
	options.Selector = selector
	if options.ID == "" {
		options.ID = ID()
	}
	err = c.Call(ctx, http.MethodPost, "/api/reservations", ReservationRequest{ReservationOptions: options, Job: job}, &record)
	if err != nil {
		var api *HTTPError
		if errors.As(err, &api) {
			return record, err
		}
		return record, fmt.Errorf("%w: reservation add was not confirmed: %v", ErrReservationResponseInvalid, err)
	}
	if record.ID != options.ID || record.Selector == "" || record.Job != bound.ID || record.Revision < 1 || record.State == "" {
		return record, fmt.Errorf("%w: queue did not return the persisted reservation for this binding", ErrReservationResponseInvalid)
	}
	return record, nil
}

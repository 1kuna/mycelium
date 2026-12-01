package myce

import (
	"context"
	"net/http"
	"net/url"
	"os/user"
	"time"
)

func (c Client) ActiveExclusions(ctx context.Context) ([]ComponentExclusion, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var records []ComponentExclusion
	if err := c.Call(ctx, http.MethodGet, "/api/exclusions", nil, &records); err != nil {
		return nil, err
	}
	active := []ComponentExclusion{}
	for _, record := range records {
		if record.Active {
			active = append(active, record)
		}
	}
	return active, nil
}

func (c Client) UpdateExclusion(ctx context.Context, request ComponentExclusionRequest) (ComponentExclusion, error) {
	var current ComponentExclusion
	if request.SetBy == "" {
		owner, err := user.Current()
		if err != nil {
			return current, err
		}
		request.SetBy = owner.Username
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := c.Call(readCtx, http.MethodGet, "/api/exclusions/resolve?selector="+url.QueryEscape(request.Selector), nil, &current)
	cancel()
	if err != nil {
		return current, err
	}
	request.Selector, request.IfRevision = current.Selector, &current.Revision
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err = c.Call(writeCtx, http.MethodPost, "/api/exclusions", request, &current)
	return current, err
}

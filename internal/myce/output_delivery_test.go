package myce

import (
	"context"
	"net/http/httptest"
	"testing"
)

func deliveryClient(t *testing.T, q *Queue) Client {
	t.Helper()
	api := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	t.Cleanup(api.Close)
	return Client{URL: api.URL, Token: "test"}
}

func advanceDelivery(t *testing.T, q *Queue) {
	t.Helper()
	if err := q.advanceOutputDelivery(context.Background()); err != nil {
		t.Fatal(err)
	}
}

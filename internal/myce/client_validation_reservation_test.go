package myce

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAddValidationReservationRequiresConfirmedReceipt(t *testing.T) {
	for _, body := range []string{"", "null", "{}", `{"id":"validation","selector":"host=fixture","job":"check","revision":0,"state":"ready"}`} {
		t.Run(body, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "GET /api/jobs/check":
					_ = json.NewEncoder(w).Encode(Job{ID: "check", State: "queued"})
				case "POST /api/reservations":
					fmt.Fprint(w, body)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			client := Client{URL: server.URL, Token: "fixture"}
			_, err := client.AddValidationReservation(t.Context(), ReservationOptions{
				ID: "validation", Selector: "host=fixture", Owner: "operator", MaxLifetime: "3h", Reason: "host validation",
			}, "check", true)
			if !errors.Is(err, ErrReservationResponseInvalid) {
				t.Fatalf("unconfirmed add returned %v", err)
			}
		})
	}
}

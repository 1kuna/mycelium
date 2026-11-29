package myce

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestReviewScopedDeniedWaitViewReturnsStableRefusal(t *testing.T) {
	q, clock, limiter := adaptiveObservationFixture(t, 2, 4)
	issue, err := q.issueScopedCredential(t.Context(), QueueCredentialRequest{
		Project: "isolated-review-project", Capabilities: []string{"read"},
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := (API{Queue: q, Token: "fixture"}).handler("", clock)
	finishObservation := holdObservationHTTP(t, handler, "/api/jobs/selected-deadline?view=wait")
	defer finishObservation()
	releasePressure := observationPressure(limiter, clock, time.Millisecond)
	defer releasePressure()

	request := httptest.NewRequest(http.MethodGet, "/api/jobs/unknown-fixture?view=wait", nil)
	request.Header.Set("Authorization", "Bearer "+issue.Token)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusForbidden {
		t.Fatalf("scoped access to the denied wait view: got HTTP %d, want 403", response.Code)
	}
}

func TestReviewScopedFollowerReturnsCoordinatorRequiredForMemberRoutes(t *testing.T) {
	follower := &sharedQueueMember{cfg: SharedQueueMemberConfig{Token: "fixture"}}
	q, _ := fixture(t)
	issue, err := q.issueScopedCredential(t.Context(), QueueCredentialRequest{
		Project: "isolated-review-project", Capabilities: []string{"read"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []struct{ method, path string }{
		{http.MethodGet, sharedReplicaPath},
		{http.MethodPost, sharedTurnPath},
	} {
		request := httptest.NewRequest(target.method, target.path, nil)
		request.Header.Set("Authorization", "Bearer "+issue.Token)
		response := httptest.NewRecorder()
		follower.ServeHTTP(response, request)
		if response.Code != http.StatusServiceUnavailable ||
			response.Header().Get("X-Myce-Error-Code") != scopedCoordinatorRequiredCode {
			t.Errorf("follower %s %s: got HTTP %d, want scoped_coordinator_required", target.method, target.path, response.Code)
		}
	}
}

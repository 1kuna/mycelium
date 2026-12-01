package myce

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"
)

// A published record can take arbitrarily long to decode. An
// accepted receipt must finish while that decode is still blocked, including
// keyed replay, and must keep the committed policy and frozen spec.
func TestSubmitReceiptDoesNotDecodeHistory(t *testing.T) {
	for _, class := range []string{"experiment", "production"} {
		t.Run(class, func(t *testing.T) { checkReceiptWithoutHistory(t, class) })
	}
}

func checkReceiptWithoutHistory(t *testing.T, class string) {
	t.Helper()
	q, clock := fixture(t)
	// The receipt must not wait for the off-lock evidence build, which decodes
	// the held history record in synchronous test mode.
	disableIdleCaptureForReadTest(q)
	budgetHost(q, 64<<20, 1)
	q.s.Jobs["retained"] = &Job{ID: "retained", State: "paused", Queued: clock.Now(), Spec: spec("experiment")}
	if err := q.update(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	record := readGet(q.readRoot, "jobs/retained")
	if record.decoded.Load() {
		t.Fatal("fixture needs a lazy job publication")
	}
	decoding, resume, decoded := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go record.once.Do(func() {
		close(decoding)
		<-resume
		record.value, record.err = decodeReadJob(record.data)
		close(decoded)
	})
	<-decoding
	defer func() { close(resume); <-decoded }()
	handler := API{Queue: q, Token: "test"}.Handler()
	s := spec(class)
	s.SubmissionKey = "fixture-receipt"
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	var id string
	for step := range 3 {
		if step == 2 {
			s.SubmissionKey = "cancelled-fixture-receipt"
			if _, err := q.CancelSubmission(s.Project, s.SubmissionKey); err != nil {
				t.Fatal(err)
			}
			data, err = json.Marshal(s)
			if err != nil {
				t.Fatal(err)
			}
		}
		r := httptest.NewRequest("POST", "/api/jobs", bytes.NewReader(data))
		r.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		done := make(chan struct{})
		go func() { handler.ServeHTTP(w, r); close(done) }()
		select {
		case <-done:
		case <-time.After(testWaitTimeout):
			t.Fatal("submission receipt waited for optional retained diagnostics")
		}
		var got Job
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil {
			t.Fatal(w.Code, w.Body.String())
		}
		if got.DeadlineGuidance == nil || got.Spec.SubmissionKey != s.SubmissionKey {
			t.Fatal("accepted receipt lost guidance or key", got)
		}
		if step < 2 && (got.PriorityPolicy.Tier != class || !got.DeadlineGuidance.DetailsDeferred) {
			t.Fatal("accepted receipt lost its policy/spec or implied complete diagnostics", got)
		}
		if step == 2 && (got.State != "cancelled" || got.DeadlineGuidance.DetailsDeferred) {
			t.Fatal("cancelled reservation lost its terminal receipt", got)
		}
		if step == 1 && got.ID != id {
			t.Fatal("replay created duplicate work")
		}
		id = got.ID
	}
}

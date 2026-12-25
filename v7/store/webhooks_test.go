package store

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestSubmissionHeadsUseReceiverClassAndExactUTCExpiry(t *testing.T) {
	cutoff := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	db, err := Open(filepath.Join(t.TempDir(), "queue.db"), contract.NewFakeClock(cutoff))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Write(func(tx *Tx) error {
		// The older obligation has a class the receiver no longer accepts.
		// Different timestamp offsets used to be possible on disk.
		legacy := contract.SubmissionDelivery{
			Payload: contract.SubmissionWebhook{ID: "legacy", Project: "p", Class: "experiment",
				SubmittedAt: cutoff.In(time.FixedZone("offset", 2*60*60))},
			ReceiverName: "watch", Outcome: contract.WebhookOutcome{Failures: 5},
		}
		newer := legacy
		newer.Outcome.Error = "receiver_http_503 https://private.example/token"
		newer.Payload.ID, newer.Payload.Class = "newer", "production"
		newer.Payload.SubmittedAt = cutoff.Add(time.Nanosecond)
		if err := tx.Put(SubmissionDeliveries, newer.Payload.ID, newer); err != nil {
			return err
		}
		if err := tx.Put(SubmissionDeliveries, legacy.Payload.ID, legacy); err != nil {
			return err
		}
		return tx.Put(Receivers, "p/watch", contract.Receiver{Event: contract.EventSubmitted, Class: "production"})
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Read(func(tx *Tx) error {
		heads, oldest, _, err := tx.SubmissionHeads(cutoff.Add(contract.WebhookRetention))
		if err != nil {
			return err
		}
		if len(heads) != 1 || heads[0].Payload.ID != "newer" || oldest == nil || oldest.Payload.ID != "legacy" {
			t.Fatalf("heads=%+v oldest=%+v", heads, oldest)
		}
		causes, err := tx.FailedSubmissions(cutoff)
		if err == nil && (causes.Total() != 1 || causes["unknown"] != 1) {
			t.Fatal("expected one retry with private error text suppressed")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func webhookQueryPlan(t *testing.T, tx *Tx, query string, args ...any) string {
	t.Helper()
	rows, err := tx.tx.Query("EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, ignored int
		var detail string
		if err := rows.Scan(&id, &parent, &ignored, &detail); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(plan, "\n")
}

func TestWebhookSelectionSeeksAcrossBacklog(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	finished := now.Add(-time.Hour)
	future := now.Add(time.Minute)
	db, err := Open(filepath.Join(t.TempDir(), "queue.db"), contract.NewFakeClock(now))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sub := contract.Receiver{Event: contract.EventSubmitted, Class: "production", URL: "https://example.test"}
	all := sub
	all.Class = ""
	completion := contract.Receiver{URL: "https://example.test"}
	check := func(count int) {
		t.Helper()
		if err := db.Read(func(tx *Tx) error {
			heads, oldest, retry, err := tx.SubmissionHeads(now)
			if err != nil || len(heads) != 0 || oldest == nil || !retry.Equal(future) {
				t.Fatalf("%d submissions: heads=%v oldest=%v retry=%v err=%v", count, heads, oldest, retry, err)
			}
			done, retry, err := tx.CompletionHeads(now, contract.WebhookRetention)
			if err != nil || len(done) != 1 || done[0].Job.ID != "pending" || !retry.IsZero() {
				t.Fatalf("%d receipts: heads=%v retry=%v err=%v", count, done, retry, err)
			}
			lanes := []webhookLane{
				submissionLane("p/watch", sub.Class),
				submissionLane("p/all", all.Class),
				completionLane("p/complete", now.Add(-contract.WebhookRetention)),
			}
			for _, lane := range lanes {
				head, next := lane.seekQueries()
				args := append(lane.args, sql.Named("now", webhookTimeKey(now)))
				headArgs := append(args, sql.Named("cutoff", webhookTimeKey(now.Add(-contract.WebhookRetention))), sql.Named("digest", sub.Digest()))
				headPlan := webhookQueryPlan(t, tx, head, append(headArgs, lane.filterArgs...)...)
				nextPlan := webhookQueryPlan(t, tx, next, args...)
				// Both ordinary branches constrain retry in the index. The
				// re-registration branches seek the disjoint digest ranges.
				keys, created := "<expr>=? AND ", "<expr>"
				if lane.index == "submission_delivery_class" {
					keys += "<expr>=? AND "
				}
				if lane.table == CompletionDeliveries {
					for _, seek := range []string{"jobs_supersedes (<expr>=?)", "SEARCH piece USING INDEX sqlite_autoindex_jobs_1 (id=?)"} {
						if strings.Count(headPlan, seek) != 4 {
							t.Fatalf("expected each completion branch to seek %q:\n%s", seek, headPlan)
						}
					}
					keys, created = "target=? AND ", "finished"
				}
				for _, want := range []string{
					lane.index + "_retry (" + keys + "<expr>=? AND " + created + ">?)",
					lane.index + "_retry (" + keys + "<expr><?)",
					lane.index + "_digest (" + keys + "<expr><?)",
					lane.index + "_digest (" + keys + "<expr>>?)",
				} {
					if !strings.Contains(headPlan, want) {
						t.Fatalf("%d rows: head plan missing %q:\n%s", count, want, headPlan)
					}
				}
				if !strings.Contains(nextPlan, lane.index+"_retry ("+keys+"<expr>>?)") {
					t.Fatalf("%d rows: next retry did not use an index range:\n%s", count, nextPlan)
				}
			}
			plan := webhookQueryPlan(t, tx, completionLanes)
			if !strings.Contains(plan, "completion_delivery_retry (target>?)") {
				t.Fatalf("%d receipts: completion targets did not use a distinct-key seek:\n%s", count, plan)
			}
			n, err := tx.Count(CompletionDeliveries, completionPending)
			if err != nil || n != 1 {
				t.Fatalf("%d receipts: pending index contains %d rows, err=%v", count, n, err)
			}
			t.Logf("%d backoff submissions per receiver and %d acknowledged jobs: retry range seeks and one pending completion", count, count)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	job := func(id string) *Job {
		return &Job{ID: id, State: contract.StateSucceeded, Notify: "complete",
			Spec: contract.Spec{Project: "p"}, FinishedAt: &finished}
	}
	if _, err := db.Write(func(tx *Tx) error {
		if err := tx.Put(Receivers, "p/watch", sub); err != nil {
			return err
		}
		if err := tx.Put(Receivers, "p/all", all); err != nil {
			return err
		}
		if err := tx.Put(Receivers, "p/complete", completion); err != nil {
			return err
		}
		return tx.PutJob(job("pending"))
	}); err != nil {
		t.Fatal(err)
	}
	populate := func(from, to int) {
		t.Helper()
		// Seed rows directly so this scale check measures selection without
		// generating a change-log entry for every setup write.
		series := "WITH RECURSIVE numbers(n) AS (VALUES (?) UNION ALL SELECT n+1 FROM numbers WHERE n+1 < ?) "
		if _, err := db.Write(func(tx *Tx) error {
			if _, err := tx.tx.Exec(series+`INSERT INTO jobs(id, data, project, live, finished)
				SELECT printf('ack-%05d', n), json_object('id', printf('ack-%05d', n),
					'state', 'succeeded', 'spec', json_object('project', 'p'), 'notify', 'complete', 'finished_at', ?),
					'p', 0, ? FROM numbers`, from, to, finished.Format(time.RFC3339Nano), finished.UnixNano()); err != nil {
				return err
			}
			if _, err := tx.tx.Exec(series+`INSERT INTO completion_deliveries(id, data, target, finished)
				SELECT printf('ack-%05d', n), '{"delivered":true}', 'p/complete', ? FROM numbers`,
				from, to, webhookTimeKey(finished)); err != nil {
				return err
			}
			_, err := tx.tx.Exec(series+`INSERT INTO submission_deliveries(id, data)
				SELECT target || '/' || n, json_object(
					'receiver', target,
					'payload', json_object('delivery_id', target || '/' || n, 'project', 'p', 'class', ?, 'submitted_at', ?),
					'outcome', json_object('receiver', ?, 'retry_at', ?, 'failures', 1))
				FROM numbers CROSS JOIN (SELECT 'watch' AS target UNION ALL SELECT 'all')`,
				from, to, sub.Class, finished.Format(time.RFC3339Nano), sub.Digest(), future.Format(time.RFC3339Nano))
			return err
		}); err != nil {
			t.Fatal(err)
		}
	}
	populate(0, 100)
	check(100)
	populate(100, 10000)
	check(10000)
}

func TestCompletionsKeepReceiptsAndRetryDeadline(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	finished, future := now.Add(-time.Hour), now.Add(time.Minute)
	clock := contract.NewFakeClock(now)
	path := filepath.Join(t.TempDir(), "queue.db")
	db, err := Open(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	recv := contract.Receiver{URL: "https://example.test"}
	_, err = db.Write(func(tx *Tx) error {
		for _, id := range []string{"acknowledged", "backoff", "owed"} {
			if err := tx.PutJob(&Job{ID: id, State: contract.StateSucceeded, Notify: "watch",
				Spec: contract.Spec{Project: "p"}, FinishedAt: &finished}); err != nil {
				return err
			}
		}
		if err := tx.Put(Receivers, "p/watch", recv); err != nil {
			return err
		}
		if err := tx.RecordCompletion("acknowledged", contract.WebhookOutcome{Delivered: true}); err != nil {
			return err
		}
		return tx.RecordCompletion("backoff", contract.WebhookOutcome{Failures: 3, Receiver: recv.Digest(), RetryAt: &future})
	})
	closeErr := db.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("build database: write=%v close=%v", err, closeErr)
	}
	db, err = Open(path, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Read(func(tx *Tx) error {
		// The release before this one converts a database without these again.
		var completions, custody int
		if err := tx.tx.QueryRow(`SELECT (SELECT count(*) FROM meta WHERE key='completion_deliveries'),
			(SELECT count(*) FROM settings WHERE id='core.attempt-custody-v1')`).Scan(&completions, &custody); err != nil || completions != 1 || custody != 1 {
			t.Fatalf("a new database would be converted: completions=%d custody=%d err=%v", completions, custody, err)
		}
		heads, _, err := tx.CompletionHeads(now, contract.WebhookRetention)
		if err != nil || len(heads) != 1 || heads[0].Job.ID != "owed" {
			t.Fatalf("expected only the unattempted delivery: heads=%v err=%v", heads, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Write(func(tx *Tx) error {
		return tx.RecordCompletion("owed", contract.WebhookOutcome{Delivered: true})
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Read(func(tx *Tx) error {
		heads, retry, err := tx.CompletionHeads(now, contract.WebhookRetention)
		if err != nil || len(heads) != 0 || !retry.Equal(future) {
			t.Fatalf("expected no delivery before the retry deadline: heads=%v retry=%v err=%v", heads, retry, err)
		}
		heads, _, err = tx.CompletionHeads(future, contract.WebhookRetention)
		if err != nil || len(heads) != 1 || heads[0].Job.ID != "backoff" || heads[0].Outcome.Failures != 3 {
			t.Fatalf("expected durable retry at deadline: heads=%v err=%v", heads, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

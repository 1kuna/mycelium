# Submission identity and cancellation

The wire contract behind keyed submission, cancellation and release. The
[product spec](../design-proposal.md#submission-identity-and-cancellation)
states the guarantees; the [jobs guide](../jobs.md#keyed-submission-and-cancellation)
shows how a caller uses them.

## Fenced job control
Queues advertising `fenced_job_control` serialize fenced pause, resume,
keyed cancel and placement with the job record. Pause matches the current
attempt and a new generation takes a new pause revision, including when
replacing an existing direct hold. Resume matches the current revision and
seals its generation against delayed pauses, including on runnable work.
Exact job GET exposes the persisted generation, action and revision for retry
reconciliation. See [fenced job control](../jobs.md#fenced-job-control).

## Keyed submission

`POST /api/jobs` and submit clients accept optional `submission_key`, unique within `project`. When supplied it must be 1–128 ASCII characters from `[A-Za-z0-9._:-]`; submit and cancel-by-key reject an invalid key with HTTP 400 `submission_key_invalid` before lookup or mutation. Omitting the key on submit preserves unkeyed behavior; an explicitly empty or null key is invalid. Without it, each submission is a new job. Atomically persist key, canonical client spec and job ID before replying. Identical repeated/concurrent submissions return the existing ID, even for terminal jobs; they never resurrect work. Compare client values ignoring object-key order and excluding the key and server-generated IDs, timestamps and default start deadline. An explicit client deadline remains part of the spec. A different spec returns HTTP 409 `submission_key_conflict` without mutation.

**Cancelled reservations take precedence.** The first later valid POST against a spec-less cancelled reservation binds a minimal terminal `cancelled` job with an ID and returns the normal Job shape, whatever spec was submitted: no comparison, no 409, no assignment and no execution. Preserve cancellation time. Later submissions return that cancelled job regardless of spec. Submit and cancel-by-key for the same `(project, submission_key)` each execute in one SQLite transaction under the queue's single update lock, serializing with each other. If submit commits first, cancel acts on its job; if cancel commits first, submit gets the reserved cancelled job.

| Retained identity | Lifetime and answer |
| --- | --- |
| Job key, spec fingerprint and ID | Durable replay survives job removal. |
| Cancelled reservation with no job | Retained until bound. A later submit can bind only a cancelled job. |
| Historical SHA-256 expiry marker of `(project, key)` | Retained indefinitely. Submit returns HTTP 410 `submission_key_expired`; cancel-by-key returns `unknown`. |
| No record, with intact durable marker store | Genuinely never seen; cancel-by-key records an `absent` reservation. A cache miss alone never proves absence. |


Job and file expiry follow [retention](../retention.md#job-records). Keyed replay and unresolved cleanup remain durable.

## Retained execution ledger

**Retained execution ledger.** The per-job append-only ledger shares the
existing job/replay record and transaction, not a separate service or retention
policy. Assignment, Started authorization, each native custody reservation/start,
queue outcome and exact release are durable entries. New native generations are
recorded before execution permission; port-collision replacements preserve their
own identity and release evidence within one queue attempt. Read-only API/CLI and
Python pages use immutable sequences and a fixed high-water mark, with no total
row cap. Keep all entries while the job or keyed replay answer is retained,
including after job removal. Unresolved custody is never
pruned. An expired or unknown ledger returns explicit HTTP 410
`job_ledger_unavailable`, never an empty complete history. Pre-ledger history and
older workers without native custody receipts report incomplete coverage; missing
historical custody cannot be reconstructed. See the
[ledger contract](../jobs.md#retained-per-job-ledger) for fields and commands.

SQLite reuses deleted pages. For physical compaction, follow the [offline procedure](../operations.md#queue-history-retention).

A key's acknowledged `will_not_run: true` remains true permanently, including after expiry. While a consumer operation is open, recover a lost response by retrying its stored identical spec/key. Once closed, cancel by key only, never resubmit. An expired/unknown answer leaves consumer coverage unresolved and blocks its reopen. Consumers own key generation, stored specs, operation intent and acknowledgement persistence. This promises no exactly-once external effects; keep output writes safe to repeat.

## Job reply contract

The generated [Job reply schema](../schemas/job-v1.schema.json) describes actual `Job`/`Spec` JSON output, including the minimal reserved terminal job. Identity echo is **`spec.project` and `spec.submission_key`**, never top-level fields. Stable contract fields are annotated `x-contract: "stable"`: job ID/state, project/key echo, execution identity (`machine`, `session`, `attempt`), recorded release confirmation, recorded terminal time (`finished_at`), durable cancellation time (`cancelled_at`), and optional production requeues used (`infrastructure_retries`). The state enum is `queued`, `running`, `stopping`, `succeeded`, `failed`, `cancelled`; preparation is an assigned `running` job with no `started_at` yet. Optional identity/time/release fields follow the Go JSON omission rules: absent `release_confirmed` is not confirmation; queued/reserved jobs omit machine/session, and a reserved job has attempt 0. A reservation's minimal spec preserves only project/key identity: zero/empty command, priority, needs and environment fields are valid **reply** data, not a valid new runnable submission. `reason`, progress, placement, accounting and other projections are diagnostic (`x-contract: "diagnostic"`); clients must not parse reason text or infer release from it. Diagnostics may grow. Terminal state/results stay intact when cancellation adds durable exclusion metadata.

Schemas describe wire shape, not proof of physical release or permission to consume results. Go tests regenerate the Job schema from the actual types and validate real marshalled jobs, cancellation acknowledgements and HTTP error responses. Examples cover queued, running, succeeded and reserved cancelled replies.

## Cancellation acknowledgement

Cancel by ID with `POST /api/jobs/{id}/cancel`, or by key with `POST /api/jobs/cancel` and `{project, submission_key}`. A queue with `fenced_job_control` also accepts `POST /api/jobs/control/cancel-by-key` for keyed cancel. These routes are idempotent and return `{job_id, project, submission_key, state, will_not_run, release, acknowledged_at}`. `job_id` and `submission_key` may be null where no binding exists. `acknowledged_at` echoes the stored first `cancelled_at` (or reservation cancellation time) in UTC RFC3339. Retries, reopen and reservation binding preserve it. It is null for an expired digest marker with no retained timestamp.

`will_not_run: true` durably excludes future assignments and fenced pause or resume. A batch assignment already in transit still needs its exact-attempt launch and Started approvals. Each gate refuses a request once cancellation commits. A payload authorized by Started before cancellation can race the stop, and `release` stays `pending` until release is proven. Engines retain exact execution custody and queue-authorized plans. Consumers that need execution exclusion wait for `release: "confirmed"` (or `not_applicable` when never attempted).

`release` is `not_applicable`, `pending` or `confirmed`, or null when no release fact can be established. For a retained job, release always covers **every known attempt**, regardless of whether the job is queued, active, terminal or removed. It reports `not_applicable` only when it never had an attempt, `pending` while any known attempt has unproven release (its charge remains), and `confirmed` once all known attempts are proven released. In particular, a requeued job can still have a lost, unreleased attempt. Cancelling it returns `pending`, then a repeated cancellation returns `confirmed` after that exact release is proven. Cancellation never creates release custody or placement blockers. Runtime tracking owns charges. Fresh rejoin records release only for copies from the immediately previous session (`PreviousSession`, matching the recorded old session), even without a retained release record. Older sessions remain unresolved. Pre-v3 persisted queue state is refused and never contributes inferred release evidence.

| State at cancellation | Acknowledgement |
| --- | --- |
| queued | Atomically `cancelled`; `will_not_run: true`, release follows the all-attempt rule above. |
| preparing / running / stopping | Persist cancel intent and issue stop. `will_not_run: true` immediately prevents retry/requeue. `release: "pending"` until proven, then `confirmed`; charges remain meanwhile. |
| terminal: succeeded / failed / cancelled | State/results unchanged; `will_not_run: true`, release as recorded. Consumers decide not to consume results. |
| removed, retained tombstone | `state: "removed"`, retained ID/key, `will_not_run: true`, release as recorded. |
| never-seen key | Atomically create cancelled reservation; exact project/key echoed, `job_id: null`, `state: "absent"`, `will_not_run: true`, `release: "not_applicable"`. |
| expired key, digest marker only | `job_id: null`, `state: "unknown"`, `will_not_run: true`; historical execution/release coverage is unknown, so `release: null`. Consumer coverage remains unresolved. |
| unknown ID, no retained tombstone | HTTP 404 `job_unknown`, requested ID, `state: "unknown"`, `project: null`, `submission_key: null`, `will_not_run: null`, `release: null`, no acknowledgement (`acknowledged_at: null`). Keep the obligation open. |

The [cancellation acknowledgement schema](../schemas/cancel-ack-v1.schema.json) covers successful replies; the [HTTP error body schema](../schemas/error-v1.schema.json) covers 404 `job_unknown`, 400 `submission_key_invalid`, 409 `submission_key_conflict` and 410 `submission_key_expired`. HTTP status is outside the body. The 404 body contains `code` and sanitized `error` plus the non-acknowledging nullable cancellation fields above; 400/409/410 contain `code` and sanitized `error`. All ack fields remain present, including null release for expired coverage. Examples under `docs/schemas/examples/` cover every acknowledgement row and each error.

Reservations, tombstones and markers follow the retention table. Accept a key reservation only when the exact project/key is echoed. During queue outage, preserve exact local attempt/release evidence and pending cancellation intents; send them through the API on reconnect. Queue maintenance cannot substitute for cancellation acknowledgements.

## Fan-out abort scope and read-only release

Cancelling a declared parent by ID or project/key aborts every declared piece,
materialized wave and registered dependent. Undispatched pieces stay excluded;
valid future dependencies against a retained cancelled parent bind only cancelled
jobs. Terminal state/results remain intact with `cancelled_at` exclusion metadata.
Callers cancel the parent once; they need not cancel children individually.

`GET /api/jobs/{id}` and status expose `cancellation` after cancellation, with
the same acknowledgement fields and release value as repeated cancel. A logical
parent's aggregate is `pending` for any unreleased current or old descendant
copy/host release, `confirmed` once every attempted descendant is proven released,
and `not_applicable` when neither it nor any descendant was attempted. Remaining
declared work is durably excluded. Never-assigned cancelled jobs explicitly expose
`cancellation.release: not_applicable`; this is settled exclusion, without setting
`release_confirmed` or inventing physical cleanup evidence. The current execution's
`release_confirmed` alone is never an aggregate acknowledgement.

Every retained declared parent additionally exposes read-only `cancellation_scope`,
even before cancellation. `pieces` enumerates all declared keys in declaration
order, including unaccepted/undispatched keys. Each entry has `materialized`,
`accepted`, optional `wave_id`, `will_not_run`, `release` and sorted `dependents`
(registered dependent job IDs for that piece). Piece release aggregates its wave
and dependents. `members` is a sorted flat list of all retained wave/dependent
jobs with `job_id`, `state`, `will_not_run` and aggregate `release`. Before abort,
`not_applicable` describes no attempt so far; only `will_not_run: true` establishes
durable exclusion. No job or attempt is created for an undispatched piece.

This is a snapshot of registered work, not a closed submission transaction:
future valid dependencies appear on subsequent reads and remain fenced after
abort. Retired job records and historical expired keys can prevent scope
enumeration. Once a source is no longer retained, new dependencies are
rejected. Artifact expiry is independent of scope and release custody. This
projection adds no dependency types or graph scheduler.

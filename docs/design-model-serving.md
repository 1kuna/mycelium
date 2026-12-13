# Serving a model at the requested context

Proposed for [#3249](https://github.com/1kuna/mycelium/issues/3249).
Give every client one HTTPS origin. The client names a model and a token
window. **Choose the qualified route expected to finish this turn first.**
Hold the model identity and window fixed through admission, retries and
streaming. If that contract cannot be met, say why.

The Python gateway owns turns, qualification records and desired capacity.
The queue places ordinary preemptible interactive jobs. Each attempt owns a
native engine and its outbound relay. A local agent uses the same path as
any other caller. The first release serves chat, including tool calls and
image input where qualified. One engine completes each turn.

## What to reuse

**Evidence limits.** The measurements below cover one shared CUDA system,
one slot and individual passes. Other hardware, simultaneous long prompts,
quality across quantizations and recovery under production reclaim still
need qualification.

**Upstream documentation.** A router that could choose among measured
builds while honoring queue admission and exact attempt release would
replace most of the proposed controller. The overlap is narrower.

| Existing component | Reuse decision |
| --- | --- |
| [llama.cpp server](https://github.com/ggml-org/llama.cpp/blob/b13171/tools/server/README.md) and [llama-bench](https://github.com/ggml-org/llama.cpp/blob/b13171/tools/llama-bench/README.md) | Use continuous batching, per-slot limits and speculative decoding in a single-model sidecar. Use the benchmark's separate prompt and generation sweeps for screening. Measure final candidates through the server. Its multi-model loader would have a second eviction policy. |
| [SMG](https://github.com/smg-project/smg/blob/a836f99468c473bd9a68e725b7130e10a013e956/README.md) and [llm-d Router](https://github.com/llm-d/llm-d-router/blob/2565ed77cda2eb6450daf48533b14cb55e6f50a5/README.md) | Borrow token backlog and load-aware endpoint selection. Their endpoint pickers still need a controller to qualify builds, admit replicas and fence relays. Keep one picker in the gateway. |
| [NVIDIA PAIR](https://github.com/NVIDIA/Personal-AI-Router/blob/7d1c29953cbc38714ebc920fd62129a9f583d549/README.md) | Use the idea of discovering compatible capacity across machines. Discover through authenticated worker inventory and attempt registration. An advertised engine lacks queue custody. |

**Current code.** Extend [serving.py](../clients/python/src/mycelium/serving.py),
[deployments.py](../clients/python/src/mycelium/deployments.py) and
[relay.py](../clients/python/src/mycelium/relay.py) in this repository.
They already implement HTTPS, keyed growth, restart recovery, ready-set
cutover and drain. Bring the private gateway's resident preflight,
connection fencing and tests upstream. Keep credentials, service setup,
model manifests, measurements and pool journals private. Run the lightweight
controller on the services role under [MY-45](DECISIONS.md#my-45).
Keep the queue free of model APIs and catalogs under [MY-69](DECISIONS.md#my-69).

## One request

`POST /v1/chat/completions` uses the OpenAI chat body. Supply only
`model` and `context` to select service. An SDK can put `context` in its
extra body.

```json
{
  "model": "qwen4-35b-a3b",
  "context": 262144,
  "messages": [{"role": "user", "content": "What is 71 times 70?"}]
}
```

- **Model** is an exact, case-sensitive ID bound permanently to a target
  revision, tokenizer, template, adapters and modality processors by
  digest. A new target gets a new ID. Different weight encodings must have
  verified lineage to this target and pass its quality suite. A draft can
  propose tokens only under the target's verifier. Reject unproven
  conversions, approximate acceptance and engine-selected substitutes.
- **Context** is a positive integer total window per simultaneous sequence.
  256 Ki tokens means 262,144. Use the pinned renderer to count template,
  tools, media and prompt tokens. Include reasoning in generated tokens.
  Reject a prompt leaving no output room or an explicit output limit larger
  than the remainder. With no limit, allow the remainder. Require
  `requested ≤ tested per slot ≤ native`. A larger slot enforces the
  requested budget. Disable shifting, truncation and context stretching.
  Recount at the engine before generation and refuse a renderer mismatch.
- Honor ordinary inference fields such as streaming, sampling, reasoning
  and tools only on recipes qualified for them. Reject unknown routing
  fields, including host, backend, quantization, draft and capacity.
  Launch the engine with the public ID. Validate it on buffered JSON
  and each model-bearing stream event, including fragmented events.
  Return that ID and expose target digest, recipe digest and granted
  window in response headers. A mismatch quarantines the replica.

Authenticated `GET /v1/models` lists authorized IDs, revisions, capabilities
and qualified windows, including cold ones. `GET /v1/deployments` reports
`requested_replicas` including waiting copies, `replicas` and `slots` for
ready capacity, plus starting, busy and draining counts. A busy slot is
ready. Use `?resident_only=1` to get an opaque `resident_allocation` or
null on each model row. Reads have no startup side effects.

Sending that value in `X-Mycelium-Resident-Only` makes chat conditional on
existing capacity. Bind it to the authorization scope, ID, revision,
published recipes with their windows and slots, and each child, attempt
and live relay incarnation. Reconnects and restarts invalidate it. After
current custody checks, compare the single header and register the turn
on one compatible ready relay in one gateway critical section. A busy
relay can take a bounded wait on that same connection. Recheck before
sending. Never start, resize or switch engines for a pinned turn.
Preflight itself reserves nothing.

| HTTP | Meaning and action |
| --- | --- |
| 400 / 401 / 404 | Invalid fields, invalid caller credential, or unknown or inaccessible model respectively. |
| 422 | `context_overflow` or `unsupported_feature`. Report the offending input and limit without echoing content. |
| 409 | `context_capacity` above native, `no_qualified_recipe` for missing coverage, or `replica_capacity` when no eligible machine can fit. Return the limiting reason, available capacity and maximum supported context where known. |
| 409 | `resident_unavailable` for a stale, duplicated, cross-model or otherwise unusable pin, including no compatible ready relay. Repeat preflight. |
| 503 | `not_ready` for temporary pressure, a queued or interrupted engine, or an exhausted wait. `queue_unavailable` when authority cannot be established. A failed admitted pin also gets 503 before output. Retry the whole turn. |

Include `error.code`, `error.message` and, for capacity failures,
`error.available` in slots. Add `error.max_context` and the `Retry-After`
header where known. Treat owner Off as temporary unavailability. Once
a response starts, break an interrupted stream without a success marker.
Never splice two generations.

## From a candidate to a recipe

### Evidence behind the first candidate

**Observed, 2026-12-13 ET.** The comparison and tuning reports recorded
at 05:03 and 05:37 in the private results log cover the
[#3249 example](https://github.com/1kuna/mycelium/issues/3249). Each
final run got math, code, sorting and long retrieval right at temperature
zero, seed 42, high reasoning and prompt reuse disabled. The retrieval
prompt alone used 262,200 tokens in a 272,000-token slot.

| Decoder, one core | All four cases, decode tokens/s | Long case, decode tokens/s | Long case, total seconds |
| --- | ---: | ---: | ---: |
| MTP, depth 3 | 34.58 | 18.25 | 1,042.33 |
| DFlash 2, depth 3 | 33.16 | 14.43 | 864.35 |
| DFlash 2, tuned | 29.57 | 11.54 | 526.34 |

The tuning job tried depths 2, 3 and 4, then draft KV precision and batch
size. At depth 4 with F16 draft KV, moving batch/microbatch from 128/64 to
512/256 measured 359.36 then 650.58 prefill tokens/s at 8,248 tokens.
The final run measured 36.05 short decode tokens/s and accepted 13 of 72
draft tokens on the long case. Its combined peak was 26.418 GiB. The 05:59
gateway check took 743.25 s on the long case and peaked near 26.43 GiB.
The 06:12 shared-service report records successful overlapping pinned and
ordinary chats on one ready slot, streaming and stale-pin rejection.
Additional requested copies were queued. Multi-copy throughput is open.
These are separate observations under changing load. A gate on aggregate
decode speed alone would have discarded the faster long run.

Seed the first manifest with Qwen4-35B-A3B Q4_K_M, llama.cpp b13171 on
CUDA arm64, Q8_0 target KV, BF16 DFlash 2 draft, depth 4, F16 draft KV,
512/256, one core and one 272,000-token slot. Recover exact file and build
digests from the verified inputs. Keep the 27.226 GiB comparison high
water and 29 GiB run cap distinct from the tuned peak. Reuse matching
evidence and run missing cells before publication. DFlash 2 already
serves the shared model. MTP was released after the comparison.

### Record and publication

An operator submits a versioned model manifest to a proposed
`python -m mycelium.qualification run MANIFEST`. It names the target,
permitted sources, reference checks, workload grid and candidate ranges.
The runner expands supported combinations from installed engine adapters
and fleet inventory. Each adapter supplies a pinned native launcher,
capability check, renderer, readiness probe and timing reader. Reuse
[GGUF selection](../clients/python/src/mycelium/gguf.py) and
[llama.cpp verification](../clients/python/src/mycelium/llama.py) first.
Move the fixed build map, single-accelerator assumption and publisher
list into validated adapter capabilities and operator-approved manifest
data. Permit a separately pinned draft publisher. Chat callers cannot
supply repositories, code or flags. Adding a model or compatible hardware
class uses data alone. Adding an engine protocol requires an adapter and
the same qualification.

| Immutable record | Required contents |
| --- | --- |
| Target | ID and identity digests above, native limit, source revision, ordered reference shard hashes and sizes. |
| Candidate | Target digest, quant, file manifest and conversion provenance, engine source and binary digest, environment lock, adapter version, draft revision, hashes and verifier, target and draft KV types, batch, microbatch, threads, offload, cards, slots, per-slot window and all effective flags including defaults. |
| Execution class | OS and architecture, CPU model and instruction set, backend, device model, memory layout and capacity, topology, driver and runtime versions. Exclude serial numbers and free capacity. |
| Qualification | Candidate and class digests, schema and harness versions, reference suite and acceptance policy digests, accepted job receipts and report hashes, measured cells, limits, failures, date and disposition. |

Hash canonical, sorted JSON with normalized units and explicit defaults.
The recipe ID hashes the immutable passing record. Keep a separate
versioned active index by scope and model, with multiple recipes per target.
One writer verifies evidence against accepted results, writes and syncs
records, then atomically replaces the index only if its input generation
still matches. Deduplicate repeated runs by candidate, class, suite and
trial key. Keep revocations through restart and reject stale publication.
Preserve compact evidence with the record before ordinary job results
expire. Keep files and journals outside the queue database.

### Qualification jobs

1. **Screen cheaply.** Run keyed, bounded, preemptible `eval` jobs with
   the serving launcher, staged artifacts, core binding and memory limits.
   Use the loader projection to order trials. Start at one slot. Sweep
   target encodings, draft off and compatible drafts, depth, KV types,
   batch sizes and widths. Use short prompts and an intermediate retrieval
   to narrow the grid. Keep slower choices that reduce peak memory or win
   another workload. Charge every trial through normal admission.
2. **Check answers.** Compare against the pinned reference on held-out
   generated inputs. Require every declared exact answer, stop condition,
   context count, schema and tool call to pass. Check retrieval near the
   start, middle and end at each window boundary. Require reference
   parity on the manifest's scored tasks within its predeclared tolerance
   (default zero regression). Exercise sampling and reasoning modes, stream
   assembly and concurrent isolation. Qualify OCR with image accounting
   and expected text. Exclude untested capabilities. One wrong required
   answer fails the candidate regardless of speed.
3. **Measure the finalists.** Alternate candidates over identical inputs.
   Exercise cold start, warm service, short, intermediate and near-full
   prompts, short and sustained generation, every offered occupancy from
   one through slot count and a mixed burst. Fill all slots to their
   promised windows together. Repeat each cell at least three times,
   recording raw samples, count, median and range. An interrupted run
   supplies no pass. Reject OOM, truncation, hidden offload, reduced
   parallelism, corrupt output or cleanup failure.
4. **Measure shared hardware.** Hold occupancy inside one engine fixed.
   Run it alone, then with independent replicas sharing the same device
   or host memory pool, then with a competing compute job. Vary the
   number of neighbors through the proposed packing limit. Overlap
   prefill with prefill, prefill with decode and decode with decode.
   Measure each engine's rates, simultaneous peaks and total throughput
   under the same repetition and correctness gates. Qualify only the
   sharing levels tested. Require isolated placement if sharing cannot
   be qualified or bounded.
5. **Publish coverage.** Index each cell by feature set, input length,
   output length, sequences per engine and other work sharing each
   resource. Record staging, build, load, first-token and end-to-end
   times, prompt processing time, decode time by occupied context,
   per-sequence and aggregate rates,
   draft acceptance, CPU seconds, device and host or combined high water,
   scratch and disk peaks. Compute rates from summed tokens and times.
   Save a conservative resource envelope over load and all cells. A
   wider slot count or different setting requires its own record.

The manifest authorizes rechecks when inventory or builds change. On a
new machine run a startup, parity and peak check before reusing a
matching class. Bind the receipt to the machine and its
[inventory fingerprint](../v7/probe/probe.go). Reprobe driver libraries,
CPU features and assigned devices at launch. A changed binary, driver,
hardware class, weight, template, setting or suite requires a new
matching qualification. Withdraw affected routes immediately on drift,
wrong output or a peak breach.
Finish only still-valid in-flight turns. Widen prediction ranges on
unexpected timings. Three consecutive comparable runs outside the
qualified range trigger one coalesced repeat of the affected cell.
Recheck after failure before readmission. Keep unaffected recipes available.

## How a turn gets a slot

### Ask the existing planner about cold capacity

Extend the read-only [resolve API](../v7/env/advice.go) with a
`replica_preview` mode. Today target eligibility alone cannot quote a
start time. Give it one proposed replica spec, count and admission mode.
Route this read through core for a full planning snapshot. Simulate
[replica admission](../v7/core/replicas.go) with hypothetical children
at normal rank. Discard all effects, including stops, keys, claims and
learning.

Build one shape per qualified recipe and execution class. Derive
`allowed_machines` from **all** current matching qualification receipts,
intersected with project policy. Never submit an empty set as unrestricted.
For mixed cards requiring a device constraint, preview one shape per
compatible device selector with an architecture reason. A sharded
candidate must qualify the whole placement the planner can choose.
Refresh waiting shapes when membership changes.

**Score every eligible placement before packing.** Give the
[planner](../v7/plan/route.go) one optional generic input,
`placement_cost`. For the turn's workload class the gateway reduces
the measured curves to a bounded table of estimated service times and
ranges in integer microseconds. Each row covers a variant and counts of
other holders on the selected devices and shared host pools. Cover every
admitted sharing level. Include engine load, prefill and expected
decode. Use the measured workload mix for prewarms. Keep token counts,
model logic and host preferences out of the table.

1. Apply normal eligibility, rank, fences and resource checks. For each
   eligible machine and fitting device set, derive the row from the
   planning snapshot, including earlier grants in this pass. Distinguish
   sharing a card from using separate cards. Use the measured range over
   competing phases when their phase is unknown. Reject a stale hardware
   fingerprint before using its row.
2. The planner adds its own wait, staging and build forecast to each
   row. Compare these completion estimates before either
   [card packing](../v7/plan/room.go) or machine packing can discard a
   faster choice. Use the planner's scarcity and packing order for
   overlapping ranges. Keep costs local to route comparison. They grant
   no priority, release time, backfill permission or right to move work.
3. Return the winning placement and cost breakdown for each piece,
   unknown terms, limiting hold and snapshot sequence. Coalesce only
   identical previews on the same snapshot, including cost digest and
   any proposed withdrawals. The
   gateway compares winners across shapes with already loaded capacity.
   A preview grants nothing.
4. Carry the same versioned table in the keyed replica spec. Immediate
   admission, queued placement and retries run the same comparison on
   their own current snapshot. Recompute after any change in load,
   inventory or claims. Discard a stale plan before commit. Bind the
   chosen devices to the grant. Verify the class and sharing envelope
   before loading and recheck before publishing.

Apply [rank and scarcity](design-proposal.md#how-the-queue-decides),
[memory v2](design-memory-v2.md) and disk claims first. Set the
[job minimums](jobs.md) from the validated whole-replica envelope,
including launcher and relay. Require room for the larger of that
envelope and current learned demand. Charge unified memory once as a
combined host minimum. Charge discrete RAM and device pools separately.
Keep CPU, pending growth, account slots, reserves and pressure checks
intact. A new load must fit alongside any draining allocation. Keep turn
timings out of the queue's job-duration estimator. A fast reply gives
no bound on a resident's life.

Consider CUDA, XPU, Metal and CPU together. CPU is an explicitly qualified
CPU job. Disable engine auto-fit and silent device changes. Batch on one
card when the model fits. Allow a measured, shardable shape only when
physical capacity requires multiple cards on the same host.
[Placement rulings](DECISIONS.md#my-31) · [Device width](../v7/contract/device_memory.go)

Honor owner Off immediately, including for already warm routes. Never
wake a lender. Ordinary workers take precedence over the shared role,
which lends only within its approved slice, interactive reserve and
background limits. Exclude hosts lacking the required network, isolation,
local staging or deletion capability. [MY-72](DECISIONS.md#my-72) ·
[Shared hosts](operations.md#shared-interactive-hosts)

### Compare completion times

For each authorized, healthy recipe covering the requested window and
features, estimate every ready replica, committed startup and feasible new
copy. Predict output length from completed token counts for this model,
feature set and prompt bucket, bounded by the output budget. Start with
the matching qualification median. Keep only aggregate counts and timing
errors. Use the full budget for safety and admission.

```text
finish = time until slot is free + remaining setup
       + prefill(prompt tokens, occupancy, shared load)
       + sum over bands of (tokens in band / rate(band, occupancy, shared load))
```

For a resident, simulate the remaining prompt and generation work of
active turns and earlier waiters, assigning each to the earliest free
slot. Update per-sequence rates as occupancy and sharing change. For a
new copy use the planner's complete quote. For a starting copy subtract
completed phases. Include the slowdown to existing turns on shared
hardware when simulating growth.

Use measured median times, interpolating between adjacent tested lengths
at the same occupancy. Use the slower measured neighbor for uncertain mixes.
Never extrapolate context, concurrency or memory. Prefer finite estimates
over unknown starts. If all waits are unknown, queue the best feasible
service time and replan on the next capacity event. Drop any candidate
whose earliest estimate exceeds another's latest. Among the remaining
overlapping ranges prefer lower time to first token, then an existing
slot, planner scarcity order and stable recipe ID. Expose the decision
and phase estimates to the operator by recipe and workload bucket.

**Illustrative replay in seconds**, one free slot each. A warm route
processes 1,000 prompt and 20 generated tokens/s. Another needs 4 s to
load and processes 500 and 50 respectively. With 32,768 in and 64 out,
the warm route wins 35.97 to 70.82. With 512 in and 1,024 out, loading
wins 25.50 to 51.71. A 30 s queue wait moves that turn back to the warm
route. The selector should reproduce all three outcomes.

### Forecast acceptance

Freeze the curves and output-length predictor before replaying held-out
mixed traffic. Record the prediction at arrival using only information
then available. Measure through the final token, including waits and
setup. Include cold and warm starts, bursts and mixed generation lengths.
Require at least 20 completed turns in each short/long prompt × solo/shared
hardware group. In **each** group require median absolute percentage
error ≤20% and 90th percentile ≤40%, using actual elapsed time as
the denominator. Count a timeout or missing prediction as infinite error.
Reject the forecast on failure and repeat after tuning with a fresh
holdout. These are proposed release thresholds.

### Grow, drain and recover

- Serialize reservations and demand changes per scope and target.
  Count each physical slot once across requested windows. Keep waiting
  turns in bounded gateway memory in arrival order, skipping incompatible
  slots. For the first unmet turn choose its earliest finish, including
  a new load if it wins. Simulate the remaining backlog with one more
  copy of each feasible shape. Add the one reducing total completion
  time most beyond measured uncertainty. Count starting capacity before
  considering another copy. Recompute on admission, completion, capacity
  change and loss. Replace a stranded queued shape when a better one
  becomes available. Cancel just the surplus child in a mixed-state
  fan-out. Fence the key when withdrawing an entire submission.
  Reserve a slot before sending. Hold it through completion or confirmed
  cancellation. On ambiguous disconnect withdraw the relay until a
  fresh handshake confirms occupancy.
- Submit each increment as a keyed identical fan-out via
  [queued replicas](services.md#queued-replica-admission). Different
  shapes have separate parents. Share a pending start among callers.
  Bound admission by the gateway startup deadline and client disconnect.
  Bound first-byte and decode waits separately using measured upper
  times for the actual window and output budget plus observed jitter.
  Propagate the same remaining deadline through the relay. A short
  fixed timeout would drop the measured long prefill. On overload or
  expiry release the waiter, cancel unused growth and return 503.
- Preserve authenticated operator `PUT /v1/replicas` for prewarming,
  separate from inference. A model, window and exact copy count or
  minimum `agents` slots use the same recipes. Immediate growth takes one
  homogeneous fan-out covering the delta, with atomic admission or 409
  reporting capacity in the requested unit. Publish after all are ready.
  Cancel just that growth on timeout. Immediate demand expires on release
  or clean shutdown. `queue: true` persists the warm target, accepts mixed
  parents and returns 202 while below target, then 200. Repetition
  reconciles the same demand. A smaller queued count shrinks the target.
  Zero withdraws prewarms and drains surplus. Preserve the existing
  target at migration.
- **The warm floor is a target for spare capacity.** Keep excess elastic
  copies for one measured reload interval after last use. Under pressure
  or contention the gateway voluntarily yields even the last idle warm
  copy. Idle means no active, reserved or waiting turn, including pinned
  turns. A lower tier never orders an interactive stop.
- When another model, qualification job or batch job is blocked, pass
  the gateway's unused queued and idle child IDs in preference order to
  the read-only preview.
  Core simulates their withdrawal against the ranked queue. Return only
  the blocking subset needed for the waiter to start, preferring waiting
  copies, then idle ones with the least reload benefit. If none helps,
  keep the copies. Recheck idleness and desired generation while
  unpublishing each chosen copy. Journal the yield, cancel just those
  children and keep charging them until exact release. An uncertain
  cancellation bars reuse.
- Keep yielded demand in the journal across restart. Show requested,
  ready and yielded counts and the blocking reason. Suppress warm-only
  resubmission while the waiter still needs the opening. Keep unmet
  prewarm targets at the gateway. On a capacity change restore them
  one copy at a time using immediate admission. In core, condition all
  warm-only admissions on spare room at commit. Refuse growth that
  adds a stop or delays another runnable job compared with the same
  snapshot without it. Reconsider on the next change. New calls still
  create ordinary interactive demand.
- Replicas can displace only lower-ranked resumable work through normal
  planning. Wait for non-saving work. On production or higher-ranked
  reclaim, remove the relay from selection and give current requests
  the full interactive stop grace. Respect owner and safety stops and
  cooperative XPU cleanup. Reuse the queue's restarted child after fresh
  verification. Never manually move a victim. Retry an unpinned buffered
  turn only before client-visible output, on another eligible replica
  within the original deadline. Propagate disconnect cancellation.
  [Interactive preemption](DECISIONS.md#interactive-preemption-2026-12-11)

## Custody and storage

**One writer per origin.** Journal the queue identity, scope, target,
desired generation, recipe, exact submission spec digest, key, parent,
children and pending releases before acknowledging a change. Persist the
key and reproducible inputs before submit. Replay an uncertain submit
with identical bytes and key or fence it by cancelling the key. On
restart reconcile releases first, adopt only matching current attempts,
discard transient waiters and remove orphan growth. Cut over a healthy
pool only after replacements are ready and the journal switch is durable.
If overlap cannot fit, report the blocker and keep valid service until
an authorized drain. Revocation always wins.

**One trust boundary per pool.** Authenticate callers over TLS. Derive
the permitted models, queue project and data policy from the credential.
Share within one authorization and accounting scope. Keep operator access
separate. The engine binds to authenticated loopback. The relay dials
out over pinned TLS with a private per-set credential. Keep caller,
queue and hub credentials out of payloads. Use `logs: none` and disable
body logging, prompt caching across callers and request traces. Discard
turn contents on completion. Keep prompts, images, answers and reasoning
out of queue records, journals, metrics and errors.
[Current service path](services.md#chat-gateway)

On relay connection and before dispatch check current running child,
attempt, machine, allocation, project and class against the journal and
queue. Check the launcher's verified file and build digests, actual
engine ID, device, flags, slot count and native per-slot limit. Reject
stopping, withdrawn, stale or replaced connections. Recheck the selected
incarnation after asynchronous work. Ignore frames from prior connections.
On uncertain authority pause new dispatch and return 503. An existing
turn may finish within worker custody and stop grace.

**Shared queue.** Use the same [current reads](design-queue-consensus.md#current-reads),
keyed submission, cancellation and [attempt fences](v7/custody-model.md)
under standalone and [#1176](https://github.com/1kuna/mycelium/issues/1176).
Batch concurrent checks by dispatch round. After an election reconcile
with the current leader before reuse. Keep preview read-only. Include
the validated cost table and spare-capacity condition in the existing
submission fingerprint and replay input, within the queue's byte limits.
Derive costs from the same committed facts on every member. No per-turn
writes, model state or new consensus commands. Snapshot under `q.mu`,
plan and do I/O outside it, recheck custody before publication.

**Weights.** Use [fleet storage](design-fleet-storage.md#what-travels)
for target, draft, tokenizer, adapters and processors. Pin repository,
full revision, complete file selection, sizes and SHA-256. Authorize
before cache lookup. Elect one downloader per scoped miss, coalesce
shared shards and reuse verified local bytes or the cheapest authorized
peer. Stage locally before load. Pin live readers. Retry failed transfers
from verified boundaries. Quarantine corrupt generations. Rebuildable
snapshots are evictable. Import unique checkpoints as durable inputs with
the required independent copies. Keep pinned runtimes in the locked
environment or verified inputs. Remove per-attempt runtime downloads.

Feed predicted reuse into [base placement](design-fleet-storage.md#placement-without-tuning).
Charge the [same ledger](design-fleet-storage.md#one-capacity-ledger)
for downloads, extraction, private copies, builds, qualification, scratch
and overlap, once per shared allocation. Preserve disk floors including
at least 40 GiB on Macs, owner reserves, I/O pacing and control isolation.
The [agents' host](https://github.com/1kuna/mycelium/issues/3247) keeps
no job data at rest. Exclude it as a base, peer cache and prewarm target.
Permit eligible transient compute only with a fully charged private
working set and verified deletion on success, failure, cancellation and
restart. Hold it ineligible until the role enforces this. Today's
[ephemeral mode](files.md#ephemeral-worker-data) can retain shared caches.

## Build order and acceptance

Land each slice behind the unpublished gateway entry point until cutover.
Use injected clocks, fake inventories, temporary stores and real local
HTTPS with synthetic prompts on a laptop. Native evidence is a separate
release gate. Extend the [gateway tests](../clients/python/tests/test_serving.py)
and [replica scenarios](../v7/scenario/replicas_test.go).

1. **Identity and receipts.** Implement the manifest, canonical hashes,
   active index and revocation. Import the first measured candidate.
   Reject a changed target under an existing ID, a swapped draft, partial
   shards and stale approval after a crash or concurrent revocation.

   The [record store](../clients/python/src/mycelium/qualification.py)
   accepts a pass only from an operator runner during a witnessed eval.
   Launch one ready sidecar directly in the sandbox with `sidecar_command`.
   Pin the frozen source tar containing `engine/binary` and its libraries as
   `engine.environment`. Stage the release archive, target and draft shards
   and private API key as inputs. The launcher hashes the executable and
   verifies each file before the first exec. After readiness and main start,
   the supervisor records the verified paths, hashes, expanded arguments and
   allocation outside the work directory. The operator checks custody and
   inventory, measures through the witnessed port and seals the trial only
   after the queue accepts the same attempt and confirms release. Job
   reports can supply historical measurements or failures only.

   Slice 1 requires short (up to 512 tokens and one eighth of the window),
   intermediate (1,024 through half the window) and near-full (at least
   seven eighths) prompts crossed with short (up to 128 tokens) and
   sustained (at least 512 tokens) outputs. Declare exact lengths and test
   each pair three or more times at every occupancy, including a pair that
   fills the window. Cold and warm runs and mixed bursts belong to slice 2.
2. **Qualification runner.** Implement adapter checks, eval grid, curves
   and publication. Reproduce the tuning selection on saved measurements.
   Distinguish two sequences in one engine from two independent engines
   on one device. Measure the competing-job case too. Reject unmeasured
   sharing and catch a combined peak that exceeds the budget.
   Fail wrong retrieval, bad tool arguments, loss of a slot and OOM.
   A driver or backend change removes only affected coverage. A second
   model enters via a manifest and passing jobs with zero router edits.
3. **Gateway and relay.** Port resident behavior and the request contract.
   Exercise TLS, authentication, exact context boundaries, 409 stale
   pins, 503 empty pools, reconnect during dispatch, body redaction,
   cancellation, a 743 s simulated prefill and a severed visible stream.
   Overlap pinned and unpinned turns on one busy slot. Verify no resident
   request submits work or crosses allocations.
4. **Planner cost and preview.** Two identical qualified machines have
   cached weights, equal setup and decode, and room to start. A competing
   GPU workload cuts prefill on one to 250 tokens/s versus 500 idle.
   For a 256K prompt (256,000 tokens here), require 1,024 s versus 512 s
   of prefill. Preview and actual admission, immediate and queued, must
   choose the idle machine. Swap the load after preview and require the
   grant to follow the faster machine. Repeat across two cards on one
   machine. Check equal-cost scarcity ties, zero preview effects and
   correct refusals after a racing grant, owner Off, disk or RAM pressure,
   shared reserve and changed devices. Lose the leader between submit
   and reply. Recover one parent and reject the stale attempt.
5. **Selection and elasticity.** Replay all three timing examples,
   simultaneous short and long requests, four execution classes and
   overloaded slots. Verify mixed scale-out, no double booking, bounded
   wait, idle shrink, persistent restart, failed replacement and exact
   release through a cancellation timeout. Pass the [held-out accuracy
   gate](#forecast-acceptance) and prove a systematically slow forecast
   fails. With 117 GiB usable and four idle copies charged 27.2265625 GiB
   each, about 8 GiB remains. In separate trials block a second model,
   a qualification and a batch job each needing 32 GiB. Require one
   idle release, the waiter starting after handback, no refill that
   displaces it, and recovery to four after it exits. Restart during
   yield and race a pinned turn. Verify active copies keep serving.
6. **Storage integration.** Require fleet storage's scoped peer cache,
   claims and locality before enabling multi-host loading. Race two cold
   starts and a qualification for one origin fetch per shared file and
   zero warm payload bytes. Lose a peer mid-copy, corrupt a shard, cross
   scopes and fill a disk. Verify no retained inputs, environments or
   caches on a no-retention host after restart.
7. **Native LAN qualification.** Fold [#2679](https://github.com/1kuna/mycelium/issues/2679)
   into this gate. On an authorized disposable fleet, request the example
   at 262,144 and verify DFlash 2 by digest. Repeat the 262,200-token
   retrieval at 272,000. Qualify a second class or model by data alone.
   Exercise 40 concurrent LAN turns, representative chat and OCR parity,
   unauthorized access, resize refusal, production reclaim during a
   stream, exact exit, reload and successful retry. Check actual peaks,
   first-token and completion distributions, accepted outputs, custody
   and privacy. Repeat the forecast gate with measured native contention
   before enabling shared placements. Close #2679 only with this evidence.
8. **Cutover and deletion.** Rehearse offline journal conversion on
   copies. Match existing keys, accepted job identities and manifests.
   Replace sets using old engine aliases or lacking readiness proofs.
   Migrate callers to the two selectors, requesting 272,000 for turns
   that used the full example slot. Prove restart and handback, then
   switch one origin. Remove the private overlay, per-model and extra-job
   launch paths, decoder aliases, fixed request timeouts, ad hoc deployment,
   `PUT /v1/deployments` and old routing heuristics. Retire superseded
   pools after release. Ship [service instructions](services.md) and
   the [embedded skill](../skills/mycelium/SKILL.md) in that release.
   Verify the retired inputs fail clearly and no old launcher restarts.

Close [#77](https://github.com/1kuna/mycelium/issues/77) as superseded on
adoption. Authenticated model discovery and load routing belong here.
An external engine owner can hand over a pinned manifest and release
the process before a qualified job starts. Attaching to unmanaged
processes would bypass admission, isolation and exact resource handback.

## Risks and questions for Zach

Sparse measurements can misrank mixed traffic. Compare predictions with
real completion times by bucket and remeasure outliers. Quality suites
can miss regressions. Revoke suspect recipes and extend the failing case.
One gateway outage interrupts streams even with a healthy replicated
queue. Journal recovery restores capacity. Callers retry interrupted turns.

- Which model should join the first one for native acceptance? I suggest
  a smaller vision model so the same run covers OCR and another host class.
- Which models should stay warm, and should all idle copies yield when
  other work needs the room? I recommend keeping the existing target,
  letting even the last idle copy yield and refilling on spare capacity.

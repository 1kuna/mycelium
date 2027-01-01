# Measuring model servers

See [the operator guide](../clients/python/README.md#measure-a-serving-candidate)
for the manifest, plan and runner. Use [measured plans](services.md#plan-one-qualified-engine-per-machine)
to compare fixed engine settings.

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

An operator submits a versioned model manifest with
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
| Target | ID and identity digests, native limit, source revision, ordered reference shard hashes and sizes. |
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
   answer fails the candidate regardless of speed. Record that rejection
   across retries. After confirmed release, finish the other candidates
   against the same suite. A failed reference stops the comparison.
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

### Forecast evaluation

Freeze the curves and output-length predictor before replaying held-out
mixed traffic. Record the prediction at arrival using only information
then available. Measure through the final token, including waits and
setup. Include cold and warm starts, bursts and mixed generation lengths.
Report sample counts, percentage errors and excess latency over the fastest
measured route for each short/long prompt × solo/shared hardware group.
Use actual elapsed time as the error denominator and count a timeout or
missing prediction as infinite error. Use a fresh holdout after tuning.

## Build order and acceptance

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

The reference grid requires short (up to 512 tokens and one eighth of the window),
intermediate (1,024 through half the window) and near-full (at least
seven eighths) prompts crossed with short (up to 128 tokens) and
sustained (at least 512 tokens) outputs. Declare exact lengths and test
each pair three or more times at every occupancy, including a pair that
fills the window. Include cold and warm runs and mixed bursts. Reproduce the tuning selection on saved measurements.
Distinguish two sequences in one engine from two independent engines
on one device. Measure the competing-job case too. Reject unmeasured
sharing and catch a combined peak that exceeds the budget.
Fail wrong retrieval, bad tool arguments, loss of a slot and OOM.
A driver or backend change removes only affected coverage.

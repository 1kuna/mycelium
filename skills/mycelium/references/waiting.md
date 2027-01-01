# Waiting and errors

## Wait

`myce wait ID` waits for the job, then prints the outcome. Run it once in the background. It carries on through queue restarts, and the job keeps running if the wait stops.

A job submitted with or attached to a [completion receiver](../t3-binding.md)
sends it one wake; a job with pieces sends one after its pieces settle. Without
a receiver, nothing wakes you, so wait on the job.
An attached `myce run` and `myce logs ID` report each retry's cause.
For several IDs, add `--summary` to print totals and explain failures.
For production jobs and jobs with `worker_data: ephemeral`, wait reports
give the cause and exit code on failure, with a `myce logs ID` command when
logs are enabled. Jobs with `logs: none` have no log excerpt.
Save each ID as it is printed, even if that submission then reports an error.
Pass several IDs to get one outcome. The wait shows how to fetch files.
Add `--out DIR` to fetch verified files for any succeeded jobs. One ID puts
files directly in `DIR`; several put them under `DIR/JOB_ID/`. Fan-out
outputs add the piece key to the path. Use `--verbose` for status, retry
notices and a wait that continues through holds.

Waits recover through queue stalls and restarts. `myce wait` exits 0 on success,
1 on failure or cancellation, 2 on a usage, API or download error, 3 on
`--timeout`, 4 on interruption and 5 when it finds `needs_you`,
`parity_required` or `cant_run_anywhere`, the holds a submitter fixes. For an
actionable hold, resolve it and repeat the wait with the same IDs. After
timeout or interruption, repeat the same wait in the background. Leave off
an explicit `--timeout` to wait until the outcome. A wait ending early
leaves the jobs in the queue. Once the jobs settle, a log read cut short
leaves their verdict intact. An interrupted file download can still end the
wait early.

It also exits 5 once every job still pending has stalled, with the counts,
each stall's evidence and the finished jobs' failures in one report. Jobs that
share a cause share a line. Other running jobs keep the wait open. Inspect
the last output with `myce logs ID` and use the wait command printed in the
report to keep waiting. Cancel only if the logs show the job is stuck.

`myce run` returns the command's own exit code, or 1 for another failed or
cancelled job. 125 means starting, waiting or downloading failed, which can
happen after the command succeeded. 126 means it stopped waiting and the job is
still there. Both print how to continue.

## Why it failed

`myce wait ID` also answers this for a job that already ended: it prints the cause, the exit code and the last output. If that shows the error, you have your answer. `myce logs ID` prints the whole log. `--project PROJECT` checks the owning project before printing logs.

A command ended by a signal has no exit code; the reason names the signal. A
command that redirects its output can leave the log empty. If the job kept
files, the message says how to fetch them ([files under kept/](results.md#keep-files-on-failure)).

A failed job carries `diagnostic_code` and a `reason` that lists every known
problem; its completion adds `next`. Fix everything listed, then resubmit with
a new key ([submit](submit.md#source-and-keys)). A pieces parent fails once
every piece settles and lists each distinct piece error.

## Why it hasn't started

`myce status ID` gives the reason, who clears it and the next step. If Mycelium or an operator owns it, leave the job and keep its ID. If you own it, fix what it names, then wait on the same ID again.

More: [hold codes](waiting-detail.md#holds) · [retries and stops](waiting-detail.md#why-an-attempt-ended) · [stalled or slow](waiting-detail.md#stalled-or-slow) · [classes and priority](waiting-detail.md#classes-and-preemption) · [status fields](waiting-detail.md#job-reply-fields) · [idle computers beside waiting jobs](waiting-detail.md#portability-gaps)

# Completion wakes

Submit work without waiting. Keep the job IDs from the receipts and hold the
printed `wake: myce wait JOB_ID` command as a background task in the submitting
thread. Its exit signals completion. For a batch, pass all its IDs to one
`myce wait` command, up to 256 IDs.

If the waiter times out or is interrupted, use the same job IDs to wait again.
Use `myce status JOB_ID` to confirm a placement notice and follow its next
action. Fetch verified output with `myce result JOB_ID --out DIR`.

A pre-tool hook can route a known heavy local launch to the matching
`myce run --entry NAME --wait --out DIR`.

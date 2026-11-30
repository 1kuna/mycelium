# Results

Detail for "Results" in [the guide](../SKILL.md#6-results).

`myce result JOB_ID --out DIR` downloads accepted outputs and verifies each
file's size and SHA-256; then apply your project's own check. Failed jobs have
no accepted outputs. `--attempt N` fetches a failed attempt's diagnostics.

Write results as relative files in the job's folder and declare them as
outputs: files, folders (`plots/`) or globs (`"logs/*.txt"`); don't tar them.
An empty folder or unmatched glob fails the output contract, even after exit
0; status `execution_cause.finalization` says which step failed.

## Keep files on failure

Don't exit 0 just to return logs. Declare
`advanced: {keep_on_failure: [logs/, {path: junit.xml, format: pytest-junit}]}`;
a failed attempt publishes them as `kept/NAME`, fetched with
`myce result JOB_ID --attempt N --out DIR`.

## Copy outputs to the NAS

If `myce status --json` lists `async_nas_output_delivery_configured` in
`queue_capabilities`, set `output_delivery: async_nas`. The queue delivers to
the NAS in the background; use the NAS copy only after
`delivery.state: verified`. Don't write to the NAS from job code.

## Retention and release

Finished jobs' files are kept 72 hours by default, then return
`result_expired`. Download what you need in that window. For large outputs,
write to your project's own storage inside the job and return a small
path/size/SHA-256 receipt. To free space early:

```sh
myce file holdings --project P
myce file release plan --project P JOB_ID... > release-plan.json
# review, then apply: irreversible
myce file release apply --accept-expiry release-plan.json
```

## Hold files for a retry

If `queue_capabilities` lists `retry_file_pins`, pin the exact files a retry
needs before they expire:

```json
{
  "project": "example",
  "key": "retry-batch-17",
  "expires_at": "2026-11-30T00:00:00Z",
  "sources": {
    "FULL_SOURCE_JOB_ID": [
      {"sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", "size_bytes": 123}
    ]
  }
}
```

`myce file pin create REQUEST.json` returns an `id`; put it in the retry spec's
`retry_pin` field and bind the files with `after:` or `files:`. `expires_at`
is at most 72 hours ahead. `myce file pin status|release --project P PIN_ID`
inspects or gives up a pin.

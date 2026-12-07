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
`myce result JOB_ID --attempt N --out DIR`. A `format` also lists the failed
tests in its `summary.json`; it replaces the removed `diagnostics.reports`.

## Standalone files

`myce file get` verifies downloaded bytes before publishing the destination.
`myce file put FILE` uploads a blob. Add `--project NAME` to upload it as that project's.

## Retention

Finished jobs' files are kept 72 hours by default, then return
`result_expired`. Download what you need in that window. For large outputs,
write to your project's own storage inside the job and return a small
path/size/SHA-256 receipt.

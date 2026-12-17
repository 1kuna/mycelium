# Results

Detail for "Results" in [the guide](../SKILL.md#submit-and-get-the-result).

`myce result JOB_ID --out DIR` downloads accepted outputs and verifies each
file's size and SHA-256; then apply your project's own check. Failed jobs have
no accepted outputs. `--attempt N` fetches a failed attempt's diagnostics.

Write results as relative files in the [work folder](execution.md#attempt-folder)
and declare them as outputs: files, folders (`plots/`) or globs
(`"logs/*.txt"`); don't tar them. Folder and glob outputs skip the inputs the
worker staged there, listed in `.myce-inputs.json`, and every `.myce-*` name.
To return a staged input, name it as a single-file output. An empty folder or
unmatched glob, counted after those skips, fails the output contract even
after exit 0; `execution_cause` explains it.

## Keep files on failure

Don't exit 0 just to return logs. Declare
`advanced: {keep_on_failure: [run.log, {path: junit.xml, format: pytest-junit}]}`.
Each path is one regular file in the work folder; a folder, symlink or missing
file is skipped. A failed attempt publishes them as `kept/NAME`, fetched with
`myce result JOB_ID --attempt N --out DIR`.

An adapter with r6.77's `advanced.diagnostics` fails with `adapter_invalid`.
Move each `diagnostics.reports` entry into `advanced.keep_on_failure` as is.

## Standalone files

`myce file get` verifies downloaded bytes before publishing the destination.
`myce file put FILE` uploads a blob. For reusable private Python dependencies,
use the [project wheel upload](submit.md#prebuilt-python-wheels).
If the queue’s cold copy is unavailable and you still have the file,
uploading it again can restore a hot copy.

## Retention

Finished jobs' files are kept 72 hours by default, then return
`result_expired`. Download what you need in that window. For large outputs,
write to your project's own storage inside the job and return a small
path/size/SHA-256 receipt.

The queue can expire a finished job family after seven days, once release
is confirmed and receipt retention has elapsed. After expiry, status, logs
and keyed repeats can no longer find it.

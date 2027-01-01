# Results

`myce result JOB_ID --out DIR` downloads accepted outputs and verifies each
file's size and SHA-256; then apply your project's own check. Failed jobs have
no accepted outputs. `--attempt N` fetches a failed attempt's diagnostics.
`--project PROJECT` checks the owning project before downloading.

Write results as relative files in the [work folder](execution.md#attempt-folder)
and declare them as outputs: files, folders (`plots/`) or globs
(`"logs/*.txt"`). Folder and glob outputs skip the inputs the
worker staged there and reserved top-level `.myce-*` names.
To return a staged input, name it as a single-file output. An empty folder or
unmatched glob, counted after those skips, fails the output contract even
after exit 0; `execution_cause` explains it.

For a project command with named outputs, the log and result list the
five largest omissions, then summarize up to five folders and total the
rest. `myce wait JOB_ID` shows omissions only on a computer with the submission
receipt. For failed jobs use `myce result JOB_ID --attempt N --out DIR`.
Paths inferred from the command and edits to submitted files stay
outside the 100 MiB allowance for new unnamed files. Sizes are measured once
when the command ends, so growing files can push the result over that amount.
Rerun with `--output PATH` for each file you need. The queue never got
those bytes. After a failed command, the worker may still have them under
`attempts/JOB_ID-N/work/` in its state directory until retention ends or
disk pressure clears them. Private workers can clear them immediately.

When returning edits, Mycelium keeps a result aside if replacing the local
file would break hard links. The command prints where to find that copy.

## Keep files on failure

Don't exit 0 just to return logs. Declare
`advanced: {keep_on_failure: [run.log, {path: junit.xml, format: pytest-junit}]}`.
Each path is one regular file in the work folder; a folder, symlink or missing
file is skipped. A failed attempt publishes them as `kept/NAME`, fetched with
`myce result JOB_ID --attempt N --out DIR`.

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

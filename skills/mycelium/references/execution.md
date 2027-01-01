# Private data and saves

## Private data

For customer or private work, set `advanced: {worker_data: ephemeral}` in the entry or job file. This keeps Linux work on native workers. After settlement the worker deletes that non-resumable attempt's private files. In a job file use `run: {command: [python3, analyze.py]}` and `inputs: {analyze.py: analyze.py}`. Check it with `myce spec check --resolve --files-from . job.yaml`, then use `myce submit --files-from . job.yaml` to get the ID.

Use `myce status ID --history` to identify every attempt, and `myce status ID --json` for the proof. Each attempt needs an entry under `worker_data_deletions` with `verified: true` and the scopes in `removed`. Until every attempt has one, treat it as not deleted. The queue keeps its usual copies, and the worker can keep allowed caches. [What gets deleted](https://github.com/1kuna/mycelium/blob/main/docs/files.md#ephemeral-worker-data)

## Long jobs that can resume

If the program already saves its progress and starts again from it, add `--resumable` (an individual saved entry uses `advanced: {resumable: true, checkpoint: local_files}`). It must load the last save before working, save into `MYCE_CHECKPOINT_DIR`, and save and exit on SIGTERM. Test a restore first. [How to write saves](https://github.com/1kuna/mycelium/blob/main/docs/files.md#resumable-jobs)

For Python jobs, `checkpoint.due()` spaces periodic saves using their size, save time and interruption rate. Save explicitly on a stop and at completion.

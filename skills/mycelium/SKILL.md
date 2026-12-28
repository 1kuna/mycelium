---
name: mycelium
description: "Run a script, trials with different arguments, a test suite or any command from a project on your shared computers with `myce run -- COMMAND`, without a commit or setup. Also project jobs and GPU work, or agent prompts to a shared local model. Use before running anything heavy on your own machine, and when submitting, waiting for, fetching, prioritizing or troubleshooting a Mycelium job, creating or changing a `.mycelium/adapter.yaml` entry, or making work portable across machines."
---

# Mycelium

Put `myce run --` in front of the command you would run here. A script alone works too, like `myce run hello.py`. In Git, the command runs in the same subfolder with the project from the root. Outside Git, only named files and local Python modules go along. Mycelium picks the machine. No commit, entry or setup.

```sh
myce run -- ./scripts/test.sh                                       # whatever runs your tests here
myce run -- python3 try.py --seed {} --out out/{}.json ::: 1 2 3     # one run per value
myce run --gpu cuda -- python3 train.py                             # or xpu, metal. Default: CPU
```

This one call is the whole job. It sends the files as they are on disk, waits, prints the output and outcome, and brings back edits and new files. A failure comes with its cause. Run it in the background: it ends with the job.

Only work that can't run anywhere else names a kind of machine: `--os macos` or `--os linux/arm64`, `targets` or `variants` in a saved entry, `targets` in job YAML. Every limit leaves fewer machines that can start it.

## Submit and get the result

| Need | Command |
| --- | --- |
| No project files, such as `uname -a` | `myce run --portable=false -- COMMAND` (empty directory, the worker's own tools) |
| Several different commands | Add `--id-only` to each `myce run` to get its ID, then one `myce wait ID1 ID2 ...` |
| An ID you already have | `myce wait ID`. It returns when the job ends, with its output or its cause |
| A saved project entry | `myce run --summary --entry NAME`. Add `--out DIR` for its output files. [Create one](setup-project.md#try-a-fresh-project-on-a-laptop) |
| Where a command could run, without running it | `myce run --resolve --summary -- COMMAND` |
| A look at jobs now | `myce status` in the project's folder for its jobs, `myce status ID1 ID2 ...` for some, `myce status --project NAME --since 24h` for finished ones too |

- **Ask once.** `myce wait` gives the result, so skip `status` and `logs`. Run it in the background without `--timeout`, however long the queue, and carry on or end your turn: its exit wakes you. Exit 5 means a job needs you: fix the cause, then wait again with the same IDs. In T3, `t3_background_wait` keeps your thread working. Or use [wakes](t3-binding.md).
- **Files.** Edits and new files go along. A file Git ignores goes only if the command names it or you add `--input PATH`. Write settings first: `myce run -- PYTHONPATH=src pytest`.
- **Credentials.** Commands and saved entries refuse likely credentials in source, including test fixtures. For a harmless fixture in a saved entry, exclude it from source first, then use `myce run --entry NAME --input DEST=PATH`. For unattended jobs, declare `inputs: {DEST: PATH}` in the entry or call Python’s `client.run_entry(NAME, inputs={"DEST": "PATH"})` with the same mapping. Whole Git archives respect `export-ignore` in `.gitattributes`. For selected Git paths, directories or tar snapshots, leave the fixture outside the selected files.
- **Again.** Repeating a command with the same files returns the saved result, or rejoins the job if it is still running, also when you can't tell whether it was sent. Add `--key NAME` to really run it again.
- **Large results.** Name every large file you need with `--output PATH`. With named outputs, new unnamed files over 100 MiB combined stay behind, largest first. Sizes are measured once when the command ends, so a file still growing can go over. Edits and paths inferred from the command still return. Without named outputs, large returns get a warning and come back in full.
- **Results** stay for 72 hours. `myce wait JOB_ID` lists left-out files only when this computer has the submission receipt. For failed results, use `myce result JOB_ID --attempt N --out DIR`.

[Files, tools, trials, job files and pieces](references/submit.md) · [Examples](references/quickstart.md) · [Outputs](references/results.md)

## Declare GPU and memory needs

Leave sizes out unless you measured them. For a GPU that must have a certain amount of memory, use `--needs '{platform: [cuda, xpu], min_device_memory_gb: 16}'`. [GPU recipes, sharding and sizes](references/gpu.md)

For a known scratch minimum, set `advanced.disk.min_scratch_bytes` in the
job file. On a worker sharing the queue's volume, a job waiting only for
disk can automatically free space from files already verified on cold
storage. The worker still leaves its disk floor free.

## Handle a wait or failure

- **Exit codes.** `myce run` returns the command's own code, 125 if Mycelium failed, and 126 if it stopped waiting while the job goes on. `myce wait` returns 0 for success, 1 for a failure or cancellation, 3 for its timeout and 5 when a job needs you.
- **`cant_run_anywhere`.** No attached machine fits, and the reason names what is missing. The job stays queued until one joins. Change the command, or drop the job with `myce cancel ID`. There is no need to check the machines yourself.
- **Timed machine hold.** Keep submitting normally. Status names the hold and its end. Operators can [set or lift a hold](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#hosts-and-devices).
- **Queued.** Normal when machines are busy. `owner mycelium` means there is nothing for you to do. Keep the job and its ID.
- **Stalled.** It has been silent far longer than earlier runs took. Read `myce logs ID`, then cancel it or keep waiting with `myce wait --verbose ID`.

[Every hold, exit cause and field](references/waiting.md) · [Pause, resume, cancel](references/control.md)

## Make the job portable

The receipt shows where the job ran and reports placement limits when a job waits or machines are excluded. Commands run on any machine that has their tools, so lock dependencies for Linux and macOS. After changing an entry run `myce portability --all --summary`. Pin a machine only for its architecture or where data must stay. Production work needs committed source and approved machine kinds. [Locks, variants, parity and pins](references/portability.md)

## More

| Task | Read |
| --- | --- |
| Long runs that save and resume, private data, progress | [execution](references/execution.md) |
| Urgent or spare-capacity work: `--priority urgent`, or `--priority low --preemptible` | [priority](references/waiting.md#set-priority) |
| Prompts to a shared local model, from an agent or Python | [models](references/models.md) |
| Many items through one loaded model | [pipelines](https://github.com/1kuna/mycelium/blob/main/docs/v7/pipelines.md) |
| Something here needs a quiet network for a few minutes: `myce quiet 20m`, then `myce quiet off` | [quiet network](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#keep-a-computers-network-quiet-for-a-while) |
| Showing someone the computers at work | `myce watch` |
| Setting up the command, the skill or a project | [setup](setup-project.md) |
| Faster Go builds | [Go cache](references/go-cache.md) |
| Running the computers | [operations](https://github.com/1kuna/mycelium/blob/main/docs/operations.md) |

If Mycelium was confusing, slow or wrong, say so with [`myce feedback`](references/feedback.md).

## Dedicated Linux workers

Run `myce dedicate` over SSH on a joined headless Ubuntu worker. Review
`myce health` for security updates, pending restarts and watchdog state.
If the health hook fails, the queue keeps serving and retries in the background.
Machine alerts use `myce queue alerts set`, `myce queue alerts test`, and `myce health`.
Check the queue log for the cause.
Follow the [maintenance drain](https://github.com/1kuna/mycelium/blob/main/docs/operations.md#dedicate-a-linux-gpu-worker)
before a restart. Use `myce dedicate --undo` to restore settings.

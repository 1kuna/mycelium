# Files, tools and results

`myce run --help` lists the options. `myce run --resolve -- COMMAND` shows where a command could run, and why not elsewhere, without starting it.

## What goes

The project's tracked files with your edits, new files Git doesn't ignore, and files the command names. If only the script names a file, add `--input PATH`.

Git history stays here. If a script picks tests by comparing with `main`, run that part here and send the tests it names.

## Tools and packages

Mycelium detects supported project locks and looks for tools the command and its scripts call. If it misses one, add `--needs '{tools: [rg, zstd]}'`. For another lock file, add `--lock ci/requirements.txt`. Leave sizes out, because Mycelium measures them.

Boot and test an iOS simulator in the same job. [Simulator tests](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md#ios-simulator-tests)

## What comes back

New and changed files return to the same places, even after failure. Keep a result with `--output PATH` and download it with `--out DIR`. If you edited a file meanwhile, yours stays and the message points to the returned copy. Results stay for 72 hours by default.

## Several jobs

For one command on many values, use `:::`. Otherwise submit each with `--id-only`, then run one `myce wait ID1 ID2 ...` in the background.

More: [job files and stages](https://github.com/1kuna/mycelium/blob/main/docs/jobs.md) · [locks and private wheels](https://github.com/1kuna/mycelium/blob/main/docs/environments.md) · [inputs and outputs](https://github.com/1kuna/mycelium/blob/main/docs/files.md) · [saved entries](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md) · [Python](https://github.com/1kuna/mycelium/blob/main/clients/python/README.md)

# Runnable examples

Use the installed `myce` CLI with its existing queue configuration. To try the
examples without fleet credentials, start a shell with `myce dev -- sh`.

## Run one command

```sh
myce run --wait -- sh -c 'echo "hello from $(uname -sm)"'
```

In Git, the job gets the project and starts in your current subfolder.
Outside Git, a command like `myce run -- python3 demo.py data.csv` sends
the named files and local Python imports. With no local files, the example
above runs in an empty folder using the worker's tools. Add `--portable=false`
to get that behavior inside Git too.
With `--wait`, the CLI streams its logs and returns its exit code, even with `MYCE_NOTIFY`
set. Use `myce run --id-only -- COMMAND ARGS` to save an ID for a
[single wait on several jobs](../t3-binding.md#wait-once-for-a-set-of-jobs).

## Fetch a verified file

```sh
myce run --out accepted --output result.txt -- sh -c "printf 'mycelium-ease-audit-ok\n' > result.txt"
cat accepted/result.txt
```

`--out` waits, downloads each declared output and verifies its size and SHA-256.

## Create and run a reusable entry

Use a disposable Git project with no environment lock. Run `git init` in a new
directory if needed and configure a Git commit identity.

```sh
myce init --entry hello --output result.txt -- sh -c "printf 'mycelium-ease-audit-ok\n' > result.txt"
```

This writes `.mycelium/adapter.yaml` with the following entry. The `project`
field takes its name from your directory.

```yaml
project: example
entries:
  hello:
    run: {command: [sh, -c, printf 'mycelium-ease-audit-ok\n' > result.txt]}
    outputs: {result.txt: results}
```

The entry sends the files on disk. Ignore the fetched files and local receipts
before running it.

```sh
printf 'accepted/\n.mycelium/receipts/\n' >> .gitignore
git add .gitignore .mycelium/adapter.yaml && git commit -qm "Run hello on Mycelium"
myce run --out accepted
```

## Run the same entry from Python

With the [Python client](https://github.com/1kuna/mycelium/blob/main/clients/python/README.md)
installed, run this from the same project with an OpenSSL build of Python.
It reuses the job when the frozen inputs and key match.

```python
from pathlib import Path
from mycelium import Client

client = Client.from_installed()
client.run_entry("hello", out="accepted")
assert Path("accepted/result.txt").read_bytes() == b"mycelium-ease-audit-ok\n"
```

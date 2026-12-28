# Set up a project

## Find the installed CLI

If `command -v myce` finds nothing, add the default install paths:

```sh
export PATH="$HOME/.local/bin:$HOME/.local/share/mycelium/worker:$PATH"
command -v myce
```

The queue and every worker keep that file on the fleet's release. On a computer that only submits jobs, run `myce upgrade` to bring it to the same release.

Ask the owner for custom install paths. Leave credential files private.

## Make the usual test command use Mycelium

Put the choice in the project's existing test script, so agents get it without
being told. This pytest script runs from the project root and sends the working
files, including edits. Use the project's own lock path.

```sh
#!/bin/sh
if [ "${1-}" = --here ]; then
    shift
elif [ -z "${MYCE_JOB_ID-}" ] && command -v myce >/dev/null 2>&1; then
    exec myce run --wait --lock tools/tests/uv.lock -- python -m pytest "$@"
fi
exec uv run --locked --project tools/tests python -m pytest "$@"
```

`--here` is for tests that need this computer. Return the job's exit code, and
don't rerun locally on a failure or a lost connection. For four groups with
`pytest-split` in the lock, append `--splits 4 --group {} ::: 1 2 3 4` to the
remote pytest arguments.

Check a passing and a failing run with uncommitted edits. In the same change,
remove reminders and hooks whose only purpose was to send tests to Mycelium.
Then ask a fresh agent to run the tests, and another to run them in several
groups, without naming Mycelium. If work stayed local unexpectedly, fix the
default command.

## Try a fresh project on a laptop

In a throwaway folder, create `input.txt` containing `fresh project` and this
`report.sh`:

```sh
set -eu
mkdir -p output/nested
tr a-z A-Z < input.txt > output/result.txt
printf 'done\n' > output/nested/receipt.txt
```

Start `myce dev -- sh` there (a temporary queue with two fake workers), then:

```sh
git init -q
myce init --entry report --output output/ -- sh report.sh
printf 'accepted/\n.mycelium/receipts/\n' >> .gitignore
git add . && git commit -qm "Run report on Mycelium"
myce run --out accepted
cat accepted/output/result.txt accepted/output/nested/receipt.txt
```

Expect `FRESH PROJECT` and `done`. Repeating the run adopts the same job.
Exit the shell to remove the dev queue.

## Install the agent skill

`myce skill install` installs the current release's guide in each agent
home. `myce skill status` lists copies. Edited or symlinked copies require
`--replace`, which backs them up. `myce skill show` prints the guide.

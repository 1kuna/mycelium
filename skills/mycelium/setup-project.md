# Set up a project

Adopting Mycelium is one `.mycelium/adapter.yaml` and one command per run.

## Find the installed CLI

A non-interactive shell can miss user bin folders. If `command -v myce`
finds nothing, add the default install's stable paths for this shell:

```sh
export PATH="$HOME/.local/bin:$HOME/.local/share/mycelium/worker:$HOME/.local/share/mycelium/queue:$PATH"
command -v myce
```

For a custom install, ask the installation owner for the path. Don't read
credential files or start a local queue instead.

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
myce run --entry report --out accepted
cat accepted/output/result.txt accepted/output/nested/receipt.txt
```

Expect `FRESH PROJECT` and `done`. Running the same `myce run` again adopts
the same job. Exit the shell to remove the dev queue; your files remain.

## Existing project

1. If the project still uses profiles, move them to entries. First, with
   the old CLI and the original profile, rerun any unconfirmed submission
   with its key until it returns a job. Conversion changes the default key,
   and an old key refuses with exit 65. Then
   move its command, inputs and checks into an adapter entry. For generated
   jobs, write an adapter with `project` and `entries` and submit it with
   `myce run --adapter FILE --entry ENTRY`.
2. Prove one real run with `myce run --entry NAME --wait --out DIR`, then
   apply your project's result check.
3. Switch callers to that command or Python `client.run_entry`.
4. Pick the entry's [class](references/waiting.md#classes-and-preemption).


Keep accepted keys and receipts while switching; a new key for the same work
duplicates it. Production entries keep explicit targets until the project
approves each machine kind with `myce parity add` after an output comparison
(MY-19, MY-51).

## Install the agent skill

`myce skill install` writes this guide, for the release the binary runs,
under each agent home (`~/.claude`, `~/.agents`, `$CODEX_HOME`). `myce skill
status` shows each copy. Edited or symlinked copies are kept and reported;
`--replace` replaces them and backs up the old folder. Other harnesses can
read it with `myce skill show`.

# Set up a project

## Find the installed CLI

If `command -v myce` finds nothing, add the default install's paths:

```sh
export PATH="$HOME/.local/bin:$HOME/.local/share/mycelium/worker:$HOME/.local/share/mycelium/queue:$PATH"
command -v myce
```

For a custom install, ask its owner for the path.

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

Expect `FRESH PROJECT` and `done`. Repeating `myce run` adopts the same job.
Exit the shell to remove the dev queue.

## Existing project

1. Update `.mycelium/adapter.yaml`. Use
   [the adapter guide](https://github.com/1kuna/mycelium/blob/main/docs/adapter.md)
   to migrate profiles or extension folders into entries with variants.
2. Run `myce run --entry NAME --wait --out DIR` and check the result.
3. Switch callers to that command or Python `client.run_entry`.
4. Pick each entry's class on purpose
   ([classes](references/waiting.md#classes-and-preemption)).

Keep accepted keys and receipts to avoid duplicate work. Compare results and
approve machine kinds with `myce parity add` before dropping explicit
production targets (MY-19, MY-51).

## Install the agent skill

`myce skill install` installs the binary's bundled guide in each agent home.
`myce skill status` reports copies. Use `--replace` to back up and replace an
edited or symlinked copy. Other harnesses can use `myce skill show`.

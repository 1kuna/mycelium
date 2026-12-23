# Set up a project

## Find the installed CLI

If `command -v myce` finds nothing, add the default install paths:

```sh
export PATH="$HOME/.local/bin:$HOME/.local/share/mycelium/worker:$PATH"
command -v myce
```

The queue and every worker keep that file on the fleet's release. On a computer that only submits jobs, run `myce upgrade` to bring it to the same release.

Ask the owner for custom install paths. Leave credential files private.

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

## Migrate a retired profile

1. With the old CLI and profile, replay unconfirmed submissions using their
   original keys. Then move commands, inputs and checks to adapter entries.
   Conversion changes the default key. Reusing an old key exits 65. Submit
   generated adapters with `myce run --adapter FILE --entry ENTRY`.
2. Run `myce run --entry NAME --out DIR` and check its results.
3. Switch callers to that command or Python `client.run_entry`.
4. Pick the entry's [class](references/waiting.md#classes-and-preemption).

Keep accepted keys and receipts to avoid duplicate work. List explicit
production targets with [accepted output parity](SKILL.md#make-the-job-portable)
(MY-19, MY-51).

## Install the agent skill

`myce skill install` installs the current release's guide in each agent
home. `myce skill status` lists copies. Edited or symlinked copies require
`--replace`, which backs them up. `myce skill show` prints the guide.

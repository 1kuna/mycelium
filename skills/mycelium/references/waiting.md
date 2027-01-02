# Failed, slow or stopped

- **Why did it fail?** `myce wait ID` reports the cause and the command's exit code when available. Read the command's exit code in the report. The wait itself exits 1 for a failed job. `myce logs ID` prints the retained log.
- **A required tool is missing.** If compatible workers have checked and all lack a required tool, an ordinary standalone submission is refused with the fix. A worker that can run the job may still need to come online or finish other work.
- **A shared input needs NAS access.** If all compatible computers report that they lack a NAS root, allow one with NAS access or ask whoever runs the computers to configure its NAS root. A temporary outage retries.
- **Why hasn't it started?** `myce status ID` says why and who clears it. If that isn't you, leave it in line. After the command starts, status shows the last recorded placement wait for that attempt when available.
- **The wait was interrupted.** That doesn't stop the job. Wait on the same ID again.
- **Cancel, pause or change priority:** `myce cancel`, `myce pause` and `myce priority`. `--help` shows what each needs.

To wake a T3 thread on job completion, [set up a completion receiver](../t3-binding.md).


## Host maintenance

`myce host status HOST` lists what the worker is waiting for in
`waiting_for`. A quiescent host can still report `disk_cleanup` for released
attempts. The worker retries, and `myce health` shows failures that persist
for an hour.

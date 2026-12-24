# Report workflow friction

Use `myce feedback` when a Mycelium workflow is confusing, costly, blocked or
surprising, even if you completed it. You can send a report independently.
Use an authenticated HTTPS queue for remote reports. Loopback accepts HTTP.

```bash
myce feedback <<'JSON'
{"outcome":"Retrieve outputs for two finished jobs","observed":"I found the single-job result command before finding that wait accepts several IDs","impact":"I checked each job separately","topic":"batch results"}
JSON
```

Write short observations in `outcome`, `observed` and `impact`. Optional
fields are `expectation`, `workaround`, `job` (a Mycelium job ID),
`suggestion` (a hypothesis), and `topic` (a short workflow label for grouping).
Leave out credentials, customer content, private paths, prompts and raw logs.
Save the receipt. `received` means the queue stored it. `pending` means it is
saved on this client. A later report also attempts delivery, or run
`myce feedback flush` from the same account and queue profile when it is back.

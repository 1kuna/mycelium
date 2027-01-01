# Machine alerts

Sign in to the computer running the queue as the account that installed it.
Choose **one** destination. The queue picks up changes within a few seconds
without a restart.

- **Webhook** — save the HTTPS URL in a private file, then run
  `myce queue alerts set < webhook-url`. The receiver gets a JSON POST.
  Private HTTP receivers also work. Redirects are refused.
- **Executable** — run
  `printf '%s\n' "$HOME/bin/notify" | myce queue alerts set`.
  The queue runs this exact path without arguments and passes JSON on stdin.
- **Apprise** — with Apprise configured for the queue account and
  `jq` installed, save the following as `~/bin/notify`, run
  `chmod +x ~/bin/notify` and use the executable option above.
  Use absolute tool paths if the service has a different PATH.

  ```sh
  #!/bin/sh
  message=$(jq -er .text) || exit 78
  exec apprise -b "$message"
  ```

Run `myce queue alerts test`. Look for “Destination accepted the test alert”
and check the destination for a marked test. Acceptance confirms the receiver
acknowledged it. If a real alert fails, `myce health` shows why and for how
long. If delivery is paused, fix the destination and run `myce queue alerts test` again.
Use `myce queue alerts off` to disable delivery.

After five minutes without check-ins you get one down message. After two
minutes of steady check-ins you get one back message. Machines lost together
share a message. Queue downtime does not count. For longer planned restarts
and upgrades use `myce host off HOST --reason maintenance` beforehand and
`myce host on HOST` afterwards. Replace `HOST` with the machine’s `id` under
`hyphas` in `myce status --json`. An active host hold
suppresses alerts unless `--only` still lets some work run there.

## Receiver contract

Every message has `kind` (test, down or back), `title`, `text`, `since`
(RFC 3339), `machines` (each with `id` and `name`), `outage_id` shared
by the pair and a unique `delivery_id`. Deduplicate by delivery ID in case
the queue restarts before saving an acknowledgement.

HTTP 2xx or exit 0 accepts. HTTP 400, 401, 403, 404, 422 or exit 78 pauses
delivery until you fix the receiver and successfully test it or set the
destination again. Other failures retry. If the outage ends before the down
message is accepted, the queue drops the pair. An accepted down still gets
its recovery. The separate `--health-hook` keeps receiving all health alerts.

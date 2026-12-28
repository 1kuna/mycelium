# Machine alerts

Mycelium can notify one destination when a machine has stopped checking in
for five minutes, and when it has checked in steadily for two minutes.
Short interruptions, machines placed off for maintenance, and machines that
have never checked in are ignored.

Set a destination on the queue machine. Give it an HTTPS URL, or an absolute
executable path. The executable receives the same JSON that a URL receives on
standard input.

    printf '%s\n' https://example.test/mycelium-alerts | myce queue alerts set
    myce queue alerts test
    myce health

The test is marked with `"kind":"test"`. A URL is accepted for any HTTP 2xx
response. A command is accepted for exit status 0. Exit status 78 and HTTP
400, 401, 403, 404, or 422 mean that the destination needs fixing. Other
failures retry with the same `delivery_id`. The queue keeps running if a
destination is unavailable.

Example command destinations include a small script that calls a provider
CLI, `apprise` installed separately, or an internal notifier. Keep credentials
in that program's own configuration. Do not put them in the queue database or
the command line.

The old `--health-hook` remains available for existing installations. It
continues to receive every health alert and is separate from these
person-facing machine alerts.

# Alerts when a device stops

Hopwake can tell a team when a device's readings stop, or go silent, and
when they are back. The alerts say exactly what the fleet page
says: the journey service judges each project's fleet every 30 seconds, as
the page does, and sends on changes.

## What is sent, and when

- A device is told about when it is **stopped** (its readings stop at a hop)
  or **silent** (no readings at any hop), on any of its channels. A device
  behind a silent gateway is told with its gateway. Devices never seen are
  not alerts.
- A stop is sent once it has lasted `after` (default 5 minutes). Nothing is
  sent in the first `quiet_after_start` (default 10 minutes) after the
  journey service starts, so a restart cannot page anyone; stops that last
  past it are sent then.
- Stops found together are grouped by state, the place readings stop and
  the reason: one message per group, naming up to 20 devices ("and N more"),
  the channels they stopped on, the service after the last hop reached, the
  reason when known (a schema break, a rejection), and a link to the device
  page, or the fleet for several. A device that stops at one place on several
  channels is one message (`"channel": "measurements, status"`); each channel
  is still resolved on its own when it is back.
- When the **tap** is not fully watching a hop (disconnected, dropping
  messages or far behind) for as long as `after`, that is told too, as
  `"state": "blind"` with the hop in `stops_at` and no devices: until it
  watches again, stops there are reported as waiting for the tap rather than
  blamed on the pipeline. A resolve follows when it watches again.
- When a device is seen healthy on that channel again, a **resolved**
  message follows for its group. A device that is merely gone from the view
  is not taken as back.
- What was told is kept in the `alerts` table for 30 days, so a restarted
  journey service neither repeats an alert nor forgets to resolve one.

- **Wrong values.** While a device is watched, its readings are checked
  against the mappings confirmed in the rules file. When they break one, that
  is told as `"state": "wrong"`, naming the field and the mapping it should
  follow. It resolves only while the device is still watched and its readings
  follow the mapping again: a watch that ends is not the values being right.

## Silences and maintenance windows

A silence keeps alerts quiet for devices matching a pattern (`SN00000042`,
`SN000000*`, `plant/edge-2/*`, a group such as `plant:P-0142` or `plant:P-01*`
(rules: `groups`), or `*` for all, including the tap), on every
channel or one, from now or from a later time (a maintenance window), for up
to 30 days. A stop a silence holds back is told when the silence ends, if it
still lasts; resolves are always told.

From a device's page, **Silence alerts** silences that device for 8 hours, and
shows a silence that covers it. With the API (the `watcher` role):

```bash
curl -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"devices":"SN000000*","channel":"measurements","from":"2026-11-22T02:00:00Z","minutes":120,"note":"firmware rollout"}' \
  https://hopwake.example.org/p/mqtt-kafka/api/silences
curl -H "Authorization: Bearer $TOKEN" https://hopwake.example.org/p/mqtt-kafka/api/silences
curl -X DELETE -H "Authorization: Bearer $TOKEN" https://hopwake.example.org/p/mqtt-kafka/api/silences/<id>
```

## Setting it up

In the project's rules file:

```yaml
alerts:
  after: 5m                 # how long a stop lasts before it is told
  quiet_after_start: 10m    # nothing is told this long after a start
  send:
    - {kind: webhook, url_env: HOPWAKE_ALERT_WEBHOOK_URL}
    - {kind: slack, url_env: HOPWAKE_ALERT_SLACK_URL}
    - {kind: teams, url_env: HOPWAKE_ALERT_TEAMS_URL}
    - {kind: email, to: [ops@example.org], from: hopwake@example.org, smtp_env: HOPWAKE_SMTP_URL}
```

Every URL and password comes from the environment variable the entry names,
set on the journey service; none is written in the rules file. A channel
whose variable is empty turns that project's alerts off, and the journey
service says so in its log at start.

| Kind | The variable holds | What is sent |
| --- | --- | --- |
| `webhook` | Any `https://` (or `http://` inside your network) URL | A JSON `POST` with the whole group (below) |
| `slack` | A Slack incoming-webhook URL | A message: the title in bold, the lines, an "Open in Hopwake" link |
| `teams` | A Teams workflow webhook URL ("When a Teams webhook request is received") | An Adaptive Card with an "Open in Hopwake" button |
| `email` | `smtp://user:password@host:587` | A plain-text mail, over STARTTLS; a server without STARTTLS is refused unless it is on the same machine |

Each send is tried four times, 2, 4 and 8 seconds apart. A failure is
logged, without the URL, and never holds up judging.

The links in messages start from `HOPWAKE_PUBLIC_URL`.

## The webhook body

```json
{
  "event": "stopped",
  "project": "mqtt-kafka",
  "channel": "measurements",
  "state": "stopped",
  "stops_at": "mqtt:fleet/+/telemetry",
  "service": "mqtt-kafka-bridge",
  "devices": ["SN00000042"],
  "since": "2026-11-20T12:41:00Z",
  "url": "https://hopwake.example.org/p/mqtt-kafka/#/device/SN00000042"
}
```

When most of a group fails together (rules: `groups`), its devices are one
message, with `"group": "plant:P-0142"` and `"group_size"`, the group's
number of devices.

`event` is `stopped` or `resolved`; `state` is `stopped`, `silent`,
`wrong` (values that break a confirmed mapping) or `blind` (the tap, not a
device);
`reason` is present when Hopwake knows why (a schema break with its message,
or a service rejecting the readings).

## Trying it

The mqtt-kafka scenario sends its alerts to a stand-in endpoint,
`webhook-sink`, with short times (`after: 2m`, `quiet_after_start: 3m`).
Start it as `reference/mqtt-kafka/README.md` says; about six minutes
later, `GET http://webhook-sink:8099/received` (inside the scenario's
network) lists the groups that arrived. On Azure, the same stand-in runs on
the data VM.

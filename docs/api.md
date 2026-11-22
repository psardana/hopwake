# HTTP API

The journey service's API, served per project at `/p/<project>/api/…` (and at `/api/…` when there is one project). Every call needs a session or a bearer token with a role in the project ([access.md](access.md)).

| Endpoint | Returns |
| --- | --- |
| `GET :8090/api/fleet?window=15m` | Every device seen, plus every expected device from the fleet list, judged from the last time each hop saw it; problems first. A fleet larger than `HOPWAKE_FLEET_LIST_MAX` (20,000) lists its devices with trouble and counts the rest (`devices_total`, `healthy_not_listed`), unless `?all=1`; `groups` has each group's counts |
| `GET :8090/api/storage` | The store's disk, for every project in it: each table's size and what a day adds at the last hour's rate, what the store needs at full retention, the taps' sampling, and the same with one reading in 10 or 50 ([sizing](sizing.md)) |
| `GET :8090/api/devices/{device}?window=15m` | Verdict, hop counts and the latest journeys of one device |
| `GET :8090/api/journeys/{journey_id}?at=` | Every hop of one reading, with payloads for watched devices. When the ID named several readings (a device that counted again from the start), the one under way at `at`, or the newest, and when the others were (`others`) |
| `POST`, `DELETE :8090/api/devices/{device}/watch` | Start or stop watching a device |
| `GET :8090/api/capture` | The redact list and the devices watched now, for hooks sending payload samples |
| `GET :8090/api/mappings` | Proposed and confirmed field mappings per channel and edge |
| `GET :8090/api/windows?window=15m` | Aggregated outputs, with the devices missing from each |
| `GET :8090/api/start` | A project's first run: each hop of its routes with the source that reads it, the newest reading seen there and whether a tap reports from it; the devices seen and watched so far |
| `GET :8090/api/aliases` | The alias pairs learned from teaching marks (taps and hooks read this) |
| `GET :8090/api/watches` | The devices watched now (taps read this) |
| `GET :8090/api/projects` | The projects the caller may see |
| `GET :8090/api/silences` | Alert silences that have not ended, current and planned |
| `POST :8090/api/silences` | Silence alerts: `{"devices", "channel", "from", "minutes", "note"}` (watcher) |
| `DELETE :8090/api/silences/{id}` | End a silence now (watcher) |

The lists taps and hooks poll (aliases, watches, capture) are answered from a copy at most 2 seconds old.

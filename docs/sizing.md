# Sizing for large fleets

What grows with a fleet, what was measured, and the settings that matter once devices are counted in millions.

## What grows

| Part | Grows with | At 1.5 million sensors, every 5 minutes |
| --- | --- | --- |
| The tap | Readings a second, not devices | About 20 % of a core and 96 MiB |
| ClickHouse's disk | Readings, times hops, times how long each table is kept | 55 GiB a day recording everything; 9.1 GiB sampling one in 10; 4.3 GiB one in 50 |
| The journey service's memory | Devices seen in the last 15 minutes | 588 MiB, with the rounds |
| One round of verdicts (the alerter's, every 30 s) | Devices that sent something since the last round, and the cores it has | 1.7 s; the first after a start, 8 s |

The figures come from `scripts/scale-test.sh` (simulated sensors over MQTT, one route with a hook hop) on the machines named below; yours depend on your hardware, your routes and how often your devices send.

## Measured

| Fleet | Machine | Tap | ClickHouse | Journey service | One round of verdicts |
| --- | --- | --- | --- | --- | --- |
| 1.5 million sensors, every 5 min (5,000 readings a second) | A laptop, Docker with 4 GB | 18 % of a core, 96 MiB, none missed | 858 MiB; 56 GiB a day | 588 MiB | 8.3 s, then 1.6 to 1.8 s |
| 10 million sensors, every 5 min (33,000 readings a second) | 8 Arm cores, 32 GB | 1.3 cores, 133 MiB, 0.6 % missed | 2.3 GiB; 372 GiB a day | 4.6 GB | 48 s, then 10 to 15 s |

At 10 million, raise `TAP_MQTT_QUEUE` (or split the topics over two taps) so the tap misses nothing, and give the journey service every core you can: it judges devices on all of them, and a round there took 10 to 15 s, well within the alerter's 30. The journey service logs each step of a round that takes over 10 s (`HOPWAKE_SLOW_ROUND`).

## Storage, and when to sample

Hopwake records a hop event for every reading at every hop, unless the tap samples. `TAP_SAMPLE=10` sends hop events for one reading in ten; the tap still counts every reading it reads.

- **What sampling keeps.** On the untyped route (`route:`), hops the tap reads are judged on its counts, so silence and stops there are found as fast; hops a hook marks are judged on the sampled readings. A typed channel (`routes:` by message type) is judged on the sampled readings: give it a `silent_after` of at least N times its period ([rules](rules.md)). Watched devices, rejections and schema breaks are always sent.
- **What it saves.** Hop events and raw spans shrink in proportion; counters and daily sightings do not. At 1.5 million sensors every five minutes, ClickHouse grew 55 GiB a day recording everything, 9.1 GiB at one in 10 and 4.3 GiB at one in 50. Past one in 10, most of what is left is the counters: about 80 GiB over 30 days at that size; a shorter `HOPWAKE_RETENTION` is the next lever.
- **Where to see it.** Once a fleet is too large to list (`HOPWAKE_FLEET_LIST_MAX`, 20,000 devices) and the store would need more than 100 GiB at full retention, the fleet page shows a Storage section: what a day adds at the last hour's rate, what the store needs once every table holds its retention, and the same with one reading in 10 or 50. `GET /api/storage` gives the same figures. Hopwake never turns sampling on by itself.
- **Retention.** `HOPWAKE_RETENTION` (hop events, counters; 30 days) and `HOPWAKE_RAW_RETENTION` (raw spans; 1 day) set how long each is kept ([how it works](architecture.md)); in the Helm chart, `journey.retention` and `journey.rawRetention`.

## The journey service at fleet scale

- It keeps the fleet's last sightings in memory between rounds, tens of bytes a device, and each round reads only what arrived since the last. After a restart, the first round reads the whole 15-minute window.
- A fleet larger than `HOPWAKE_FLEET_LIST_MAX` is judged in full but listed by its devices with trouble; healthy devices are counted, also per group. Find one by name; `GET /api/fleet?all=1` lists everything.
- Give it memory for the devices of the last 15 minutes: about 450 bytes a device while judging, so 0.6 GB at 1.5 million and 4.6 GB at 10 million, as measured, and cores: a round judges devices on every core, reads the payload shapes while it reads the sightings, and reads the groups beside them.

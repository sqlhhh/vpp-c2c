# Reading the November 29 hardware evidence

Both sessions used one EcoFlow DELTA 2. The collector listened to the vendor cloud and sampled every ten seconds. The hour run took place on November 29 UTC. The control drill took place that evening in New York, after midnight on November 30 UTC. Command times below use UTC.

| Session | What to inspect | What it shows |
| --- | --- | --- |
| One-hour charge | [Readings](soak-20261129-01_readings.csv) · [Accounting receipt](soak-20261129-01_account.json) · [Local latency statistics](soak-20261129-01_latency.json) | 360 planned slots, 360 distinct stored samples, no recorded gap. The unit charged to 100%. Available output readings were 0 W. Early slots had missing fields. |
| Fifteen-minute drill | [Readings](drill-20261129-03_readings.csv) · [Accounting receipt](drill-20261129-03_account.json) | 90 planned and stored slots. The laptop charger on the AC outlet supplied the load. A device-side hotspot interruption and an AC off/on cycle occurred in this run. |

## Command observations

These are transcribed observations from the supervised drill. The CSV records telemetry independently of the command acceptance and readbacks.

| UTC | Command or check | What the operator observed |
| --- | --- | --- |
| 01:18:13 | Signed REST PUT requested AC off | Accepted. The 3 s and 10 s configuration reads both returned AC disabled. |
| 01:18:20 | Telemetry slot | Station and AC output dropped from 28 W in the previous slot to 0 W. |
| 01:18:37 | Physical display | Output 0 W, AC outlet icon absent. |
| 01:19:08 | Signed REST PUT requested AC on | Accepted. AC was still disabled at the 3 s read and enabled at the 10 s read. |
| 01:19:20 | Telemetry slot | Station and AC output rose from 0 W to 54 W. |
| 01:19:25 | Physical display | Output 36 W, AC outlet icon visible. The laptop load varied between telemetry slots. |

The settings read back as 120 V, 60 Hz and X-Boost enabled across the cycle. This records what happened on this unit. Vendor confirmation of the command’s keep-settings values is a separate question.

## How to read a row

`received_at_utc` is the collector’s slot timestamp. `sample_id` follows that slot through delivery. `acked` in the outbox records a broker acknowledgement. `stored_in_ledger` records the subscriber’s storage state. The accounting receipt also compares against distinct records queried in InfluxDB.

The six measurement columns use watts, percent or minutes. Each has an adjacent group of quality columns. A blank value with `stale` means the pipeline withheld a frozen or unavailable reading. A numeric value with `unknown` means the collector lacked a verified device measurement time. The CSV’s `station_id` is a lab alias.

Run `python reference/walkthrough.py` from the repository root to inspect the files offline.

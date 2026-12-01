# DELTA 2 normalized station record, version 1

Offline reference contract, updated 2026-11-25. All acceptance fixtures are **SIMULATED**;
none establishes lab-unit behavior. This is a deliberately minimal power and battery
contract, not a complete DELTA 2 schema. Standard library only; no device, API,
AWS or other network calls. Legacy `src/` is outside this build.

## Mapping evidence and scope

Community sources used for the initial field mapping:

- Home Assistant EcoFlow Cloud DELTA 2 mapping:
  https://github.com/tolwi/hassio-ecoflow-cloud/blob/main/docs/devices/DELTA_2.md
- Home Assistant EcoFlow IoT DELTA 2 mapping:
  https://github.com/MichelFR/ha-ecoflow-iot/blob/main/docs/devices/power_stations/delta_2.md
- Mapping implementation cited by the plan:
  https://raw.githubusercontent.com/MichelFR/ha-ecoflow-iot/main/custom_components/ecoflow_iot/devices/power_stations/delta_2.py

During the November 23 lab check, the battery display matched
`bms_emsStatus.lcdShowSoc` (26%) while `pd.soc` read 27. `pd.soc` can lag and is
ignored, with no fallback; the fractional `bms_emsStatus.f32LcdShowSoc` is not
mapped either. `pd.remainTime` is copied in minutes with its sign: positive to full,
negative to empty. Zero is retained without inferring a mode or endpoint.
Values are copied without scaling, aggregation or physical-balance inference.
The first-contact evidence also warns that cloud snapshots can be stale while
the API reports online. Receipt time cannot establish measurement freshness.

| Normalized field | Unit | JSON type when present | Source key (literal dotted key in `data`) | Input requirement | Evidence status |
|---|---|---|---|---|---|
| `station_input_w` | W | number | `pd.wattsInSum` | optional | observed in approved 2026-11-23 lab reads |
| `station_output_w` | W | number | `pd.wattsOutSum` | optional | observed in approved 2026-11-23 lab reads |
| `ac_input_w` | W | number | `inv.inputWatts` | optional | observed in approved 2026-11-23 lab reads |
| `ac_output_w` | W | number | `inv.outputWatts` | optional | observed in approved 2026-11-23 lab reads |
| `battery_soc_pct` | % | number, 0–100 inclusive | `bms_emsStatus.lcdShowSoc` | optional | matched app display in the 2026-11-23 run 3 read |
| `battery_remain_time_min` | min | signed number | `pd.remainTime` | optional | + to full, - to empty in 2026-11-23 lab reads |

All six output fields are always emitted, with null for missing or stale values.
At least one recognized non-null input measurement is required (even if stale).
Station totals are not added to AC values: those may overlap. No site load,
solar production, grid import/export, grid frequency, net battery power,
charge/discharge mode or fault diagnosis is inferred. An AC input reading does
not identify its upstream supply. Voltage, temperature,
capacity, energy counters and control settings are excluded from version 1.
The plan says energy counters are unverified, not nonexistent. Simulator scenario
names are test metadata and must not become measured operating states.

## Input envelope (our adapter format, not a claimed vendor response)

The normalizer takes one JSON object with exactly these keys (optional keys may
be absent). No state, wall-clock lookup or previous sample is consulted.

| Key | Type / requirement | Meaning and origin |
|---|---|---|
| `schema_version` | integer 1, required | application contract version |
| `sample_id` | string, required | producer-issued ID, rule below |
| `station_id` | string, required | local alias matching `[A-Za-z0-9_-]{1,64}`; no serial or credentials needed |
| `model` | string `DELTA 2`, required | adapter-selected model |
| `source` | string `simulated` or `real`, required | explicit producer provenance |
| `simulated` | boolean, required | must equal (`source` == `simulated`) |
| `received_at` | UTC timestamp, required | collector receive time; synthetic clock for simulated data |
| `device_time` | UTC timestamp or null, optional | measurement time only when known; no vendor key is asserted |
| `snapshot_stale` | boolean, optional, default `false` | reader frozen-snapshot decision, persisted with the envelope |
| `field_times` | object, optional, default `{}` | known measurement times by recognized dotted source key; UTC timestamp or null |
| `data` | object, required | flat dotted-key measurement map |

`device_time` and `field_times` are adapter metadata, not community source keys.
A future real adapter must separately establish their origin and timestamp
semantics; never interpret cloud response time as device measurement time.
All timestamps must be valid Gregorian UTC strings exactly `YYYY-MM-DDTHH:MM:SSZ`,
years 0001–9999; no offsets, fractions, leap seconds or numeric epochs. A known
measurement time later than `received_at` is rejected (no silent clock repair).
A `field_times` key must be one of the six recognized keys and must also occur
in `data`. Validate its timestamp even when its data value is null.

Unknown top-level keys are rejected to catch misplaced metadata. Unknown `data`
keys are ignored, never copied or interpreted; a nested object is not a substitute
for a literal recognized dotted key. Non-object envelope/data/field_times is
rejected. JSON objects must have unique keys; the JSON-loading boundary must
reject duplicate keys before calling a dict-based normalizer.

## Output and provenance

Successful output contains exactly these fields:

- `schema_version`, `sample_id`, `station_id`, `model`, `source`, `simulated`,
  `received_at`: unchanged from the validated input.
- `label`: `SIMULATED` for simulated input, `REAL` for real input.
- `device_time`: input value, or null when absent.
- The six measurement fields in the mapping table.
- `quality`: object keyed by each of the six normalized measurement names.
  Each entry has exactly `status` and `measured_at`. `status` is `fresh`,
  `stale`, `unknown` or `missing`; `measured_at` is a UTC timestamp or null.

No record mixes real and simulated fields. The producer must collect each
record from one source; downstream steps preserve provenance and segregate
real and simulated runs/storage. No fallback, imputation, merging or relabeling
of failed real readings. This format can represent real records; this offline
build is authorized only to generate SIMULATED data. A syntactically valid
`source: real` record alone is not evidence of real collection or permission
for live access. Nested provenance cannot override envelope provenance.

## Missing, zero, stale and invalid values

For each recognized measurement, apply these rules:

1. Absent key or JSON null: output null and quality
   `{"status":"missing","measured_at":null}`. Do not use a prior value.
2. Otherwise require a finite JSON number (never a boolean or numeric string).
   Watts must be >= 0; SoC must be within 0–100 inclusive; remaining minutes
   may be positive, negative or zero. Fractions are preserved for both battery
   fields. Arrays, objects, NaN, infinities and out-of-range values reject the
   whole record. No maximum wattage, maximum remaining time or cross-field
   consistency requirement is imposed.
3. If `snapshot_stale` is true, every present non-null measurement emits null
   with `{"status":"stale","measured_at":null}`; absent/null measurements stay
   missing. All validation still applies, including timestamp and value rejection.
   Otherwise zero is a valid observation, not missing; preserve its numeric value.
4. Effective measurement time: an explicit `field_times` entry takes precedence
   (including null); otherwise use `device_time`; otherwise null. A null time
   yields status `unknown`, retaining the numeric value. Receipt time is never
   substituted for measurement time. The pure normalizer does not infer staleness
   from repeated values; the reader applies the separate stateful policy below.
5. Compute age in seconds as `received_at - effective measurement time`.
   Age 0 through 60 inclusive is `fresh`, retaining the number; age > 60 is
   `stale`, emitting null but preserving the effective time in quality.
   This fixed 60-second threshold is an offline acceptance policy, **not** an
   EcoFlow refresh-rate claim or request cadence. Stale records are accepted
   even if every value is stale, so downstream consumers can show gaps.

Validate envelope/provenance, all timestamps, and recognized value types before
normalizing. Return no partial record on rejection. Rejections expose a stable
code plus a useful message (no full payload or sensitive data in the message):

| Code | Condition |
|---|---|
| `invalid_envelope` | wrong structure, key, version, identity/model, ID syntax, timestamp syntax or field_times key |
| `provenance_mismatch` | invalid source/boolean pair, or ID source prefix disagrees |
| `future_measurement` | any supplied device/field time later than receive time |
| `invalid_measurement` | a recognized non-null measurement fails numeric rules |
| `no_measurements` | no recognized non-null measurements |

If several faults exist, use the first category in the table's order; within
one category the message may describe any offending field. The test fixture
checks the code only. A normalizer may raise a documented exception carrying
that code; the test runner converts it to the fixture's `expected_rejection`.

## Sample identity and end-to-end trace

A producer allocates `sample_id` **once per acquisition**, before enqueueing:
`<source>:<UUID>` where UUID is canonical lowercase, hyphenated UUID text
(`8-4-4-4-12` hex digits). The prefix must equal `source`. New acquisitions get
new IDs even if readings are identical; retries, replays of the same acquisition,
normalization, transport, storage and dashboard evidence keep the exact ID.
Never regenerate the ID at normalization or derive it from receive time alone.
The future producer must persist the ID with its raw envelope before retrying;
consumers deduplicate by ID and reject conflicting content for an existing ID.
This stateless contract validates syntax/provenance, not global uniqueness.
Seeded simulators may allocate deterministic UUIDs within a named run namespace;
replaying that same run preserves IDs, while a new run uses a new namespace.
Retain the original envelope keyed by sample_id to trace stale or ignored data.

## Executable acceptance examples

`tests/fixtures/contract/*.json` contains objects with `name`, `label: SIMULATED`,
`simulated: true`, `input`, and exactly one of `expected` (the full output) or
`expected_rejection: {"code": ...}`. Even malformed-provenance examples are
synthetic tests; they do not represent real data. Compare decoded JSON objects
exactly, ignoring object key order (JSON numbers compare numerically).

Step 2 supplies eight examples: charging, discharge, idle zeroes, partial data,
unknown measurement time, per-field stale boundary, invalid numeric value, and
provenance rejection. Steps 3–5 add the simulator, more edge cases and normalizer
unittests. Step 4 adds 09–21: missing values (all null, null despite a field
time, field time for an absent key, nested object), zero values (single zero,
zero with unknown/stale time and as 0.0, negative rejected) and stale fields (all
stale, fresh field time over stale device time, midnight boundary, future field
time on a null value, offset timestamp, future-before-invalid precedence).
The 2026-11-23 battery extension adds 22–23 (display SoC over `pd.soc`, signed
minutes) and the two missing battery entries to every earlier accepted output.
`normalizer.py`'s docstring lists how it resolves points left open here.
Run from the work directory with
`python3 -m unittest discover -s reference/ecoflow_ref/tests`.

## Step 6 review clarifications (2026-11-14)

The normalizer's documented interpretations are accepted: non-string `source`
and non-boolean `simulated` are `invalid_envelope`; other string sources or
source/boolean and ID-prefix disagreements are `provenance_mismatch`.
An ID prefix uses lowercase ASCII letters before the provenance check.
`field_times` may be absent but cannot be null. Simulator count does not change
an acquisition's ID. No new vendor measurement is introduced by these choices.

At the JSON text boundary, invalid JSON (including bare NaN/Infinity constants
anywhere, duplicate keys, or integers exceeding the interpreter decoder limit)
is `invalid_envelope` before semantic validation. For dict inputs, non-finite
recognized measurements remain `invalid_measurement`. Simulator timestamp
arithmetic outside years 0001–9999 raises `ValueError` (CLI usage error).

## Battery extension (2026-11-23)

Version 1 now always emits both battery fields and their quality entries, null
and `missing` when absent. Earlier watt-only input envelopes remain accepted.
Normalized records archived before this extension (ledger and outbox rows,
broker redeliveries) omit both battery fields and both battery quality entries.
Storage admits exactly that archived shape unchanged, under the same rules for
the four watt fields, and maps it to the same InfluxDB line as before, so its
content hash, deduplication and stored point stay the same. A partial battery
shape is `invalid_record`. Archived records are never rewritten or upgraded;
an archived outbox row resends its stored record, not a re-normalization of
its envelope. Fixture outputs include the added entries.
The simulator emits synthetic battery readings for every clean scenario and
uses a v2 UUID namespace so changed acquisitions cannot collide with earlier
watt-only simulated records. `run_local` records this simulator generation in
each run file and refuses to resume a run saved by another generation (or
before this extension), which would re-release its acquisitions under new IDs.
Existing watt draws remain unchanged. Negative
fault injection targets watts because negative remaining minutes are valid.
This extension does not authorize real-device/API access; each such run still
requires the owner's go.

## Stateful reader policy (2026-11-23)

`reader.Reader` feeds envelopes into `normalize` with no fabricated device or
field times. Successful reads therefore retain `unknown` measurement freshness.
The cloud online flag is diagnostic only and never establishes freshness.

Separately, if the entire quota data object remains identical while any of
`pd.wattsInSum`, `pd.wattsOutSum`, `inv.inputWatts`, or `inv.outputWatts` is
positive for **longer than** configurable `stale_after_s` (default 300 s), the
reader sets `snapshot_stale: true` in the envelope before normalization. The
pure normalizer clears every present non-null measurement, so re-normalizing
the stored envelope reproduces the exact record.
Those quality entries become `{"status":"stale","measured_at":null}`. Storage
accepts this shape: the snapshot was observed frozen, but its measurement time
is unknown. Missing fields remain missing. This is a conservative heuristic,
not proof of the device's physical state or a vendor refresh guarantee.
A changed quota object resets the timer. Failed acquisitions preserve the
fingerprint and monotonic start time, so unchanged age spans the gap; a
normalization failure resets the window. Idle repeats never prove freshness.
Non-simulated readers require `interval_s >= 30` and `max_reads <= 120`;
simulated readers have no such floor or cap. Every real-device run still
requires fresh owner authorization.

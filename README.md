# VPP Cloud-to-Cloud Integration

**Start here with the [illustrated team guide](docs/TEAM_HANDBOOK.md).** Follow one reading from the power station to the dashboard, then open your assignment under [Find your part](#find-your-part). The guide also comes in a [downloadable edition](docs/team_handbook.html?raw=true).

## Try it in five minutes

1. Open the [November 29 experiment](docs/evidence/README.md). Find the command that switched the outlet back on. Compare the first readback with the later one.
2. From the repository root, run `python reference/walkthrough.py` with Python 3.10 or newer. It works offline with the included data.
3. Find the reported **28 W → 0 W → 54 W** around the two commands. In the separate one-hour experiment, check that all four delivery counts equal **360**.

## How the pipeline works

Our CCNY Senior Design II team tested a question that matters to a virtual power plant operator. Can we read a remote energy device, send it a command, and verify what happened at its outlet? Our bench setup used one EcoFlow DELTA 2 powering a laptop charger.

![The telemetry path from the DELTA 2 to Grafana, and the separate command path from the operator to the outlet](docs/figures/pipeline.png)

| Path | Follow it through the system | How we check it |
| --- | --- | --- |
| **Pull** · Read the station | DELTA 2 → EcoFlow cloud → MQTT collector → normalizer → outbox → local Mosquitto broker → subscriber → InfluxDB → Grafana | Each ten-second record carries a sample ID. We compare produced, acknowledged, stored, and distinct database counts. [Delivery receipt](docs/evidence/soak-20261129-01_account.json) |
| **Push** · Switch the outlet | Operator → signed REST request → EcoFlow cloud → DELTA 2 AC outlet | The team checks the configuration readback, the reported watts, and the outlet icon on the physical display. [Command timeline](docs/evidence/README.md#command-observations) |

## Find your part

| Who | Presentation question | What to bring |
| --- | --- | --- |
| [Gina](docs/TEAM_HANDBOOK.md#gina--explain-what-a-reading-means) | What does a vendor reading mean? | A three-row field map and one traceable sample ID |
| [Matthew](docs/TEAM_HANDBOOK.md#matthew--show-how-one-record-reaches-storage) | How do we know a message reached the database? | A delivery sketch and accounting receipt |
| [Mahedi](docs/TEAM_HANDBOOK.md#mahedi--make-the-chart-tell-the-truth) | What is the difference between an outage and zero watts? | A chart with three annotated samples |
| [Ali](docs/TEAM_HANDBOOK.md#ali--decide-what-proves-the-device-acted) | What proves the outlet changed state? | An off/on timeline with readbacks and physical observations |
| [Shaoqin](docs/TEAM_HANDBOOK.md#shaoqin--connect-the-pieces-in-the-demo) | How do telemetry and control fit together? | The integrated five-minute demo |

Track the handoffs in the [team issues](https://github.com/sqlhhh/vpp-c2c/issues). The [reference guide](reference/README.md) links the runnable components, offline checks and supervised lab procedure. [Original team work](original/) preserves the October baseline, credits, code and design history.

## Report outline

| Section | Question to answer | Material to use |
| --- | --- | --- |
| 1. Objective and scope | Why does a VPP need a common way to read and control devices? What can we test with one station? | The [team handbook](docs/TEAM_HANDBOOK.md) introduces the problem and the bench setup. |
| 2. System design | Where does a vendor reading become a common record? How does an outlet command travel back? | Use the diagram above, the [field contract](reference/ecoflow_ref/CONTRACT.md), and Gina’s annotated example. Trace its sample ID through Matthew’s delivery sketch. |
| 3. Experimental method | What did we measure during the one-hour run? What changed during the separate outage and off/on drill? | Describe the ten-second cadence, the load, and Ali’s verification method using the [experiment notes](docs/evidence/README.md). |
| 4. Results | Did the scheduled records arrive? How did the station respond? | Show the [hourly delivery counts](docs/evidence/soak-20261129-01_account.json), Mahedi’s [outlet power chart](docs/figures/drill.png), and Ali’s [command observations](docs/evidence/README.md#command-observations). |
| 5. Limits and next steps | When is the age of a reading unknown? What would establish operation across multiple inverters? | Explain the stale gap, the scope of the [local timing measurement](docs/evidence/soak-20261129-01_latency.json), and the further tests needed for fleet dispatch. |

For changes to `main`, open a pull request, get a review from another team member, and wait for green CI. The [team build manual](docs/VPP_C2C_BUILD_MANUAL.md) records the contribution process.

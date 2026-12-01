# VPP Cloud-to-Cloud Integration

CCNY Grove School of Engineering · Senior Design II · Team 2

We used a cloud command to turn an EcoFlow DELTA 2’s AC outlet off and back on. A separate telemetry path recorded the load falling from 28 W to 0 W and returning to 54 W. In a one-hour run, all 360 scheduled readings reached storage.

**New to the project?** [Start with the illustrated team handbook](docs/TEAM_HANDBOOK.md). It follows one reading, explains how we verified the command, and gives each teammate a one-minute part in the presentation. A [downloadable handbook](docs/team_handbook.html?raw=true) includes both figures for offline reading.

![Telemetry from the station to the dashboard and the command path back to the AC outlet](docs/figures/pipeline.png)

## Try it in five minutes

Open the [recorded experiment](docs/evidence/README.md) in your browser, or run the walkthrough with Python 3.10+ from the repository root. No additional packages or hardware are needed.

```bash
python reference/walkthrough.py
```

## Find your part

| Who | Presentation question | What to bring |
| --- | --- | --- |
| [Gina](docs/TEAM_HANDBOOK.md#gina--explain-what-a-reading-means) | What does a vendor reading mean? | A three-row field map and one traceable sample ID |
| [Matthew](docs/TEAM_HANDBOOK.md#matthew--show-how-one-record-reaches-storage) | How do we know a message reached the database? | A delivery sketch and accounting receipt |
| [Mahedi](docs/TEAM_HANDBOOK.md#mahedi--make-the-chart-tell-the-truth) | What is the difference between an outage and zero watts? | A chart with three annotated samples |
| [Ali](docs/TEAM_HANDBOOK.md#ali--decide-what-proves-the-device-acted) | What proves the outlet changed state? | An off/on timeline with readbacks and physical observations |
| [Shaoqin](docs/TEAM_HANDBOOK.md#shaoqin--connect-the-pieces-in-the-demo) | How do telemetry and control fit together? | The integrated five-minute demo |

Track the handoffs in the [team issues](https://github.com/sqlhhh/vpp-c2c/issues). The [reference guide](reference/README.md) links the runnable components, offline checks and supervised lab procedure. [Original team work](original/) preserves the October baseline, credits, code and design history.

For changes to `main`, open a pull request, get a review from another team member, and wait for green CI. The [team build manual](docs/VPP_C2C_BUILD_MANUAL.md) records the contribution process.

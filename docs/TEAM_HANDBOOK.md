# VPP team handbook

CCNY Senior Design II · Team 2 · December 2026

**Can we tell whether a remote power station obeyed a command?** On November 29, a laptop charger was drawing 28 W from our EcoFlow DELTA 2. An operator requested AC off through EcoFlow’s cloud. The next ten-second sample reported 0 W, two configuration reads showed AC disabled, and the outlet icon disappeared from the display. When the operator requested AC on, the cloud accepted immediately, but the first readback still said off. A later readback, the returning watts and the outlet icon on the device showed when the change took effect.

That experiment is the heart of our presentation. Our deliverable is a working two-way communications pipeline, a dashboard, and evidence another teammate can inspect. Each person will explain one link in that chain and bring one piece of evidence to rehearsal.

## Follow a reading and a command

A **virtual power plant (VPP)** coordinates many small energy devices as a group. Before a coordinator can decide what to do, it needs trustworthy readings and a way to check that a device acted. Our bench project demonstrates those two capabilities on one portable station. Coordinating multiple grid-connected inverters and dispatching power to the grid are future work.

![Two paths through the lab setup. Telemetry goes from the DELTA 2 through the vendor cloud and collector to storage and Grafana. A signed control request travels back through the vendor cloud to the AC outlet.](figures/pipeline.png)

| At this stage | What happens | Where to look |
| --- | --- | --- |
| Device → vendor cloud | The station reports power and battery data. EcoFlow’s cloud relays reports to our subscribed collector using MQTT, a protocol where a publisher sends messages to a named topic and subscribers receive them. | [Live collector](../reference/ecoflow_ref/run_live.py) |
| Collector → standard record | Every ten seconds, the collector takes a slot. The normalizer translates vendor keys into six named values with units and a quality flag for each. The slot gets an ID. | [Normalizer](../reference/ecoflow_ref/normalizer.py) · [field contract](../reference/ecoflow_ref/CONTRACT.md) |
| Record → storage | A local SQLite outbox holds the record for delivery. Mosquitto, our local MQTT broker, forwards it. The subscriber uses the sample ID to recognize retries, writes to InfluxDB, and confirms storage. | [Publisher](../reference/ecoflow_ref/publisher.py) · [subscriber](../reference/ecoflow_ref/subscriber.py) |
| Storage → audience | InfluxDB stores readings indexed by time. Grafana queries the database to plot watts, battery state of charge and quality. REAL and SIMULATED data have separate dashboards. | [Real dashboard definition](../reference/ecoflow_ref/local_stack/grafana/dashboards/ecoflow_real.json) |
| Operator → outlet → verification | A signed REST request asks EcoFlow’s cloud to switch the AC outlet. REST uses individual web requests and responses. The operator checks the reported configuration, the telemetry and the physical display. | [Command code](../reference/ecoflow_ref/control.py) · [observations](evidence/README.md) |

**Two MQTT connections have different jobs.** EcoFlow’s broker brings vendor reports into our collector. Mosquitto carries our normalized records to our subscriber. A measurement can be old even when both connections are up.

## Try one sample in five minutes

**Browser only.** Open the [simulated charging example](../reference/ecoflow_ref/tests/fixtures/contract/01_charging.json). In `input.data`, find `inv.inputWatts`. In `expected`, find `ac_input_w`. Both say **500**. The station total also says 500 W because it includes AC input. Adding them would double-count the same power. AC output is a measured **0 W**. Battery charge is **null** because this example supplied no battery reading.

**On your computer.** Download [the team handoff ZIP](https://codeload.github.com/sqlhhh/vpp-c2c/zip/refs/pull/8/head) and extract it. Open a terminal in the folder containing the README. With Python 3.10 or newer, run:

```bash
python reference/walkthrough.py
```

On macOS or Linux, use `python3` if needed. On Windows, `py` also works. The exercise uses Python’s standard library and the files in this repository. Everyone can run it without a device, account, broker or cloud keys.

The first part executes the normalizer on the simulated example. The second reads the real drill CSV and prints the outage and command slots. The third counts the hour’s unique IDs and compares them with its accounting receipt. You should see **500 W**, **withheld**, the **28 → 0 → 54 W** sequence across the two commands, and **360** at each delivery stage.

## Read the hardware evidence

![Recorded AC outlet power during the November 29 drill. The outage creates a gap, the off command produces a measured zero, and the on command is followed by 54 watts.](figures/drill.png)

The drill took place on November 29 in New York. Its timestamps below use UTC on November 30. The repeated 28 W values before the shaded gap were the last available readings while the device was offline. A reported zero is a numeric value with unknown measurement age. A zero by itself cannot tell us whether the outlet was enabled.

| Question you might hear | Evidence you can show | What you can conclude |
| --- | --- | --- |
| How do you know the command worked? | At 01:18:13 UTC the cloud accepted OFF. At 01:18:20 the feed reported 0 W. For ON at 01:19:08, the 3 s read was still disabled, the 10 s read was enabled, and the 01:19:20 slot showed 54 W. The operator also saw the outlet icon return. | Acceptance, configuration readback and physical effect answer different questions. [Drill observations and CSV](evidence/README.md) |
| What happens if device Wi-Fi drops? | The device lost its hotspot while the collector remained online. After 60 s of frozen readings the collector withheld values. At 01:15:10 AC watts was blank and flagged stale. At 01:15:50 it was 43 W with unknown measurement age. | A missing measurement can still have a successfully stored row. This drill tested a device-side outage. Collector-side network recovery remains a separate live test. [Drill readings](evidence/drill-20261129-03_readings.csv) |
| Did we lose any scheduled records? | In a separate hour-long charging run, 360 ten-second slots were produced, broker-acknowledged, subscriber-stored and independently counted in InfluxDB. There were zero pending records and zero gaps. | One complete delivery run on this setup. Unknown device measurement age limits what we can say about freshness. [Hour receipt](evidence/soak-20261129-01_account.json) |
| How fast was it? | Median local slot-to-storage time was 41 ms across 360 samples. The 95th percentile was 58 ms. | These times measure the path from our collector’s slot to local storage. Device-to-cloud delay was unmeasured. [Timing statistics](evidence/soak-20261129-01_latency.json) |

The original team plan also called for sending the same command through two swappable adapters. The hardware evidence covers **one EcoFlow cloud control path**. AWS deployment, two-adapter switching and grid export are outside this result. The six-field station record also differs from the earlier proposed eleven-field site interface. [Original project plan](../original/README-original.md) · [team interface](team1_contract.md)

## Prepare your part

Use your named issue in the [team work queue](https://github.com/sqlhhh/vpp-c2c/issues) for your slide, annotated screenshot, short table or notes. Each assignment fits a first rehearsal of about 20–30 minutes. Bring your own observation and prepare a one-minute explanation. Your neighbor should be able to tell what you received, what you handed them, and how you checked it.

### Gina · Explain what a reading means

[Open Gina’s rehearsal issue](https://github.com/sqlhhh/vpp-c2c/issues/3)

Start with your original [authentication](../src/auth.py) and [poller](../src/poller.py). Compare that scheduled REST design with the EcoFlow collector’s MQTT reports. Run the five-minute exercise, then inspect the [battery fixture](../reference/ecoflow_ref/tests/fixtures/contract/22_battery_charging_display_soc.json). Which vendor field produces the displayed 26% when another field says 27%?

**Bring** a three-row field map showing the vendor key, normalized field and unit or quality. Include a measured zero and a missing value. **Hand to Matthew** one example record and its sample ID so he can explain what the broker must carry intact.

### Matthew · Show how one record reaches storage

[Open Matthew’s rehearsal issue](https://github.com/sqlhhh/vpp-c2c/issues/4)

Start with your original [MQTT publisher](../src/mqtt_publisher.py). Follow one sample ID from the [real readings](evidence/soak-20261129-01_readings.csv) to the outbox and ledger columns. Find `acked`, `stored` and `influx_distinct` in the [receipt](evidence/soak-20261129-01_account.json). Imagine the broker acknowledges a message and the database goes offline for a moment. Which count can advance before the others?

**Bring** a three-box sketch of broker → subscriber ledger → InfluxDB, labeled with one ID and the counts that verify delivery. **Hand to Mahedi** the evidence that the row behind a chart point reached the database.

### Mahedi · Make the chart tell the truth

[Open Mahedi’s rehearsal issue](https://github.com/sqlhhh/vpp-c2c/issues/5)

Open the drill plot above and its [CSV](evidence/drill-20261129-03_readings.csv). Compare `ac_output_w` and `ac_output_w_status` at 01:15:10, 01:18:20 and 01:19:20 UTC. Find the watt and quality panels in the [Grafana dashboard](../reference/ecoflow_ref/local_stack/grafana/dashboards/ecoflow_real.json).

**Bring** an annotated plot with a gap, a reported zero and the first 54 W sample after ON. Add one sentence explaining why a flat line across the gap would mislead the audience. **Hand to Ali** the timestamps and units so he can check them against the command observations.

### Ali · Decide what proves the device acted

[Open Ali’s rehearsal issue](https://github.com/sqlhhh/vpp-c2c/issues/6)

Use the [command observation table](evidence/README.md) and the [drill readings](evidence/drill-20261129-03_readings.csv). Build an OFF/ON timeline with columns for the request, the readback, the watts and the physical display. For ON, explain why the 3 s and 10 s checks led to different answers. Rehearse from the recorded evidence.

**Bring** the timeline and a verdict for each command. **Hand to Shaoqin** one verified claim and one limit, such as the difference between the display’s 36 W and a nearby 54 W sample on a varying load.

### Shaoqin · Connect the pieces in the demo

[Open Shaoqin’s rehearsal issue](https://github.com/sqlhhh/vpp-c2c/issues/7)

Trace a reading forward and the command back on the diagram. Show the [command preview](../reference/README.md), Gina’s field map, Matthew’s delivery check, Mahedi’s plot and Ali’s readback timeline. Identify where the original [adapter interface](../src/adapter.py) fits into the broader design.

**Bring** a five-minute demo outline, naming who speaks at each transition. **Hand to the whole team** an opening question, the evidence-backed answer, and the boundary between this single-device demonstration and future fleet dispatch.

## Rehearse the handoffs

| Time | Speaker | Cue |
| --- | --- | --- |
| 0:00–0:45 | Shaoqin | Introduce the laptop charger and ask how a remote operator knows the outlet changed. Point to both directions on the diagram. |
| 0:45–1:30 | Gina | Translate one vendor field. Pass its sample ID to Matthew. |
| 1:30–2:15 | Matthew | Explain broker acknowledgement and show the independent storage count. |
| 2:15–3:10 | Mahedi | Show the stale gap and the reported zero. Ask Ali which event caused each. |
| 3:10–4:15 | Ali | Use the readbacks and watt trace to establish the off/on result. |
| 4:15–5:00 | Shaoqin | Summarize the hour’s result, identify the next fleet-level question and invite questions. |

For the report, use the pipeline diagram for methods, the hour receipt for delivery results, and the drill timeline for control and outage results. A reader should be able to trace every number on a slide to a public evidence file. [Evidence index](evidence/README.md)

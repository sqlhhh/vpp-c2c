# Run the team reference

## Start with the recorded demo

From the repository root, run `python reference/walkthrough.py` with Python 3.10+. It executes a simulated field mapping and reads the two archived hardware runs. It uses only the standard library.

Preview the **push** direction from the root:

```bash
cd reference
python -m ecoflow_ref.control off
```

Expect a dry-run plan with a configuration read, one conditional PUT and two readbacks. The default opens no connection. Return to the repository root with `cd ..` before the next sections. The [team handbook](../docs/TEAM_HANDBOOK.md) explains why a successful PUT alone is insufficient evidence.

## Find the component behind each step

| Entry point | Purpose |
| --- | --- |
| [run_live.py](ecoflow_ref/run_live.py) and [mqtt_experiment.py](ecoflow_ref/mqtt_experiment.py) | Receive real reports from the vendor cloud and form ten-second collection slots. |
| [normalizer.py](ecoflow_ref/normalizer.py) and [contract fixtures](ecoflow_ref/tests/fixtures/contract/) | Map vendor fields, validate units and provenance, and label quality. |
| [outbox.py](ecoflow_ref/outbox.py) and [publisher.py](ecoflow_ref/publisher.py) | Save a record before delivery and publish it at MQTT QoS 1, which permits redelivery. |
| [subscriber.py](ecoflow_ref/subscriber.py), [storage.py](ecoflow_ref/storage.py) and [influx_writer.py](ecoflow_ref/influx_writer.py) | Track received IDs and confirm writes. |
| [local stack](ecoflow_ref/local_stack/) and [Grafana dashboards](ecoflow_ref/local_stack/grafana/dashboards/) | Run Mosquitto, InfluxDB 2 and Grafana on loopback. |
| [soak_account.py](ecoflow_ref/soak_account.py) | Compare outbox, subscriber ledger and distinct database IDs. |
| [control.py](ecoflow_ref/control.py) | Preview an AC command or perform an owner-supervised write and readback. |

## Run the automated checks

Use Ubuntu or WSL with the clone on its Linux filesystem for the full suite. Some tests check Unix owner-only file permissions. In a fresh virtual environment at the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pytest tests -q
python -m unittest discover -s reference/ecoflow_ref/tests -t reference
```

The first suite covers the original repository. The second exercises the EcoFlow reference code with fixtures, temporary databases and loopback test servers. Seven service checks are opt-in and require a running local stack.

## Owner-supervised telemetry session

The team rehearsal uses the recorded files above. For a lab rerun, use Linux, the virtual environment above, Mosquitto, InfluxDB 2 (`influxd`), Grafana and `ss`. Start from a checkout path without spaces. The station owner configures read access on the lab computer in `~/.config/vpp/ecoflow.env` (mode 600). The loader checks `ECOFLOW_ACCESS_KEY`, `ECOFLOW_SECRET_KEY`, and `ECOFLOW_SN`. Environment credentials and local service data stay on that computer.

With the station online, the owner present, and fresh approval to read telemetry, run from the repository root:

```bash
NAME=team-$(date +%Y%m%d-%H%M%S)
bash reference/real_session.sh prep "$NAME" 60 600
SEED=1 STALE=60 bash reference/real_session.sh live "$NAME" 60 600
bash reference/real_session.sh finish "$NAME" 60 600
```

This requests 60 slots at ten seconds each after startup. The final argument allows up to 600 seconds for the first data. Open Grafana at `http://127.0.0.1:13000/d/ecoflow-ref-real`. The final command prints a receipt and leaves the dashboard running. Once the operator finishes, stop this session's services:

```bash
RUN_DIR="$PWD/run-real" bash reference/ecoflow_ref/local_stack/stack.sh stop
```

A physical AC command is a separate operator action. A hardware run needs someone at the station to confirm the load and readbacks. For presentation practice, the command preview and [recorded physical observations](../docs/evidence/README.md) cover that part.

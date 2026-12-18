# VPP cloud-to-cloud pipeline for the EcoFlow DELTA 2

This code reads live power and battery data from an EcoFlow DELTA 2 through EcoFlow's
cloud, passes it through a local MQTT broker into InfluxDB, and shows it in Grafana.
It can also switch the DELTA 2's AC outlet off and on.

```
DELTA 2 -> EcoFlow cloud -> collector -> Mosquitto -> subscriber -> InfluxDB -> Grafana
```

Everything except EcoFlow runs on one laptop (127.0.0.1). We used Ubuntu on WSL2 with
Python 3.10+.

## What's in the folder

```
README.md          this file
g2_install.sh      installs Mosquitto, InfluxDB 2 and Grafana (Ubuntu)
real_session.sh    runs a session with the real DELTA 2
vpp-c2c/
  ecoflow_ref/     the pipeline: collector, subscriber, storage, AC control, tests
    local_stack/   service config, Grafana dashboards, stack.sh (start/stop/status/reset)
  src/, tests/     an earlier version written against a simulated SolarEdge cloud;
                   src/adapter.py is the place to plug in another inverter brand
```

Run every command below from this folder (the one with `vpp-c2c/` in it).

## 1. Install (once)

```bash
python3 -m venv .venv_g1
.venv_g1/bin/pip install -r vpp-c2c/requirements.txt
sudo bash g2_install.sh
```

Keep the venv name `.venv_g1`, because the scripts look for it. `g2_install.sh` leaves
the system services off. `stack.sh` starts its own copies on ports 18831 (MQTT),
18086 (InfluxDB) and 13000 (Grafana). Each run folder must be named `run-something`
and sit in this folder.

## 2. Try it without the device (simulated data)

Set this up in each terminal you use:

```bash
export PYTHONPATH=vpp-c2c RUN_DIR=$PWD/run-sim
export MQTT_MODE=local MQTT_HOST=127.0.0.1 MQTT_PORT=18831 MQTT_TOPIC_ROOT=solar/
export MQTT_CLIENT_ID=ecoflow-ref-publisher STATION_ID=sim-delta2-01
PY=.venv_g1/bin/python
```

Start the services, then the subscriber (terminal 1):

```bash
bash vpp-c2c/ecoflow_ref/local_stack/stack.sh start
mkdir -p run-sim/demo
$PY -m ecoflow_ref.subscriber --run-dir run-sim --ledger run-sim/demo/ledger.sqlite \
    --log-file run-sim/demo/subscriber.log
```

When `run-sim/demo/subscriber.log` shows `subscribe`, send 60 simulated readings
(terminal 2):

```bash
$PY -m ecoflow_ref.run_local --scenario charge --run demo --count 60 --interval-s 1 \
    --start now --seed 0 --run-dir run-sim/demo --outbox run-sim/demo/outbox.sqlite \
    --log-file run-sim/demo/producer.log
```

Watch it at http://127.0.0.1:13000/d/ecoflow-ref-sim. When the producer exits,
stop the subscriber with Ctrl+C. Then count what made it to the database and stop
the services:

```bash
$PY -m ecoflow_ref.soak_account --run demo --outbox run-sim/demo/outbox.sqlite \
    --ledger run-sim/demo/ledger.sqlite --interval-s 1 --planned 60 \
    --influx-config run-sim/secrets/influx.json
bash vpp-c2c/ecoflow_ref/local_stack/stack.sh stop
```

`PASS` means every reading sent was stored once. Use a new `--run` name and folder
for each try. `stack.sh reset` wipes `run-sim` completely.

## 3. Connect the DELTA 2

Make an account on the EcoFlow developer site (developer.ecoflow.com), add the DELTA 2,
and put your keys in `~/.config/vpp/ecoflow.env` (`chmod 600`, never in the repo):

```
ECOFLOW_ACCESS_KEY=...
ECOFLOW_SECRET_KEY=...
ECOFLOW_SN=...          # the DELTA 2 serial number
ECOFLOW_API_HOST=       # leave blank for api-a.ecoflow.com (Americas)
```

Check the connection. This only reads, it changes nothing on the device:

```bash
PYTHONPATH=vpp-c2c .venv_g1/bin/python -m ecoflow_ref.first_contact --dry-run
PYTHONPATH=vpp-c2c .venv_g1/bin/python -m ecoflow_ref.first_contact
```

## 4. Run a session with the DELTA 2

Close the EcoFlow phone app first. Pick a new name each time. `360` readings at 10 s is
one hour, and `600` is how many seconds to wait for the first data:

```bash
NAME=real-20270201-01
bash real_session.sh prep "$NAME" 360 600     # starts the services and the subscriber
SEED=1 bash real_session.sh live "$NAME" 360 600   # collects; someone stays at the device
bash real_session.sh finish "$NAME" 360 600   # stops the subscriber and counts
```

The dashboard is http://127.0.0.1:13000/d/ecoflow-ref-real, and the counts are in
`run-real/sessions/$NAME/account.json`. Stop the services afterwards with
`RUN_DIR=$PWD/run-real bash vpp-c2c/ecoflow_ref/local_stack/stack.sh stop`.

## 5. Turn the AC outlet off and on

Plug a load into the AC outlet (we used a laptop charger) so you can see it change.
Without `--owner-go` the script only prints what it would send:

```bash
PYTHONPATH=vpp-c2c .venv_g1/bin/python -m ecoflow_ref.control off
```

To really send it, someone has to be at the device. Give a new file name for the log:

```bash
PYTHONPATH=vpp-c2c .venv_g1/bin/python -m ecoflow_ref.control off --owner-go \
    --confirm AC-OUTPUT-OFF --journal ac-off-1.jsonl
PYTHONPATH=vpp-c2c .venv_g1/bin/python -m ecoflow_ref.control on --owner-go \
    --confirm AC-OUTPUT-ON --journal ac-on-1.jsonl
```

It reads the setting back after 3 s and 10 s. The 3 s reading can still show the old
state, so go by the 10 s one.

## 6. Run the tests

```bash
cd vpp-c2c
../.venv_g1/bin/python -m pytest -q ecoflow_ref
../.venv_g1/bin/python -m pytest -q tests
```

Run the two folders separately, because both have a file named `test_mqtt_publisher.py`.

## Good to know

- Use the MQTT feed. The HTTP reply stops updating once the EcoFlow app is closed.
- The DELTA 2 only sends a value when it changes. It has no usable clock, so readings are
  stamped with the time we received them.
- The DELTA 2 only works on 2.4 GHz Wi-Fi, and it turns itself off after about 2 hours idle.
- The EcoFlow docs don't say what to send for AC settings you want to leave alone. We used
  the values from tolwi/hassio-ecoflow-cloud (xboost=255, out_voltage=-1, out_freq=255).
  They worked on our unit but they aren't official.

## Team

EE 59867 Senior Design II, The City College of New York, Fall 2026.

- Shaoqin Li: integration and adapters
- Gina Celentano: data collection and normalization
- Matthew Rolfo: messaging and the bridge
- Mahedi Hasan: storage and visualization
- Ali Abughazaleh: verification and documentation

Advisors: Professors Mohamed Ali and Ahmed Mohamed.

AI tools were used to assist this project, including parts of the code, the
documentation and the report.

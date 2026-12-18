"""EcoFlow DELTA 2 pipeline: EcoFlow cloud -> normalizer -> MQTT -> InfluxDB -> Grafana.

Main modules:
    run_live       real feed: EcoFlow MQTT /quota -> outbox -> local broker
    run_local      same path with simulated data
    normalizer     checks one reading and builds the station record
    simulator      fake DELTA 2 readings for tests and demos
    outbox         SQLite queue so nothing is lost if the broker is down
    publisher      MQTT publish (local broker by default)
    subscriber     local broker -> ledger -> InfluxDB
    storage        SQLite ledger and InfluxDB point mapping
    influx_writer  InfluxDB 2 write and check (localhost only)
    soak_account   counts a run end to end (sent vs stored)
    control        AC output on/off command
    first_contact  one-off read-only API test

Normalizing and the ledger use only the standard library; MQTT needs paho.
The source keys come from the EcoFlow docs and tolwi/hassio-ecoflow-cloud.
"""

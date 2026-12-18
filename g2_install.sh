#!/usr/bin/env bash
# Installs Mosquitto, InfluxDB 2 and Grafana for the local stack. Run with sudo on Ubuntu.
# Stops at the first error. The system services are left switched off; stack.sh starts its own copies.
set -euo pipefail
apt-get install -y mosquitto mosquitto-clients curl gpg
install -d -m 755 /etc/apt/keyrings
curl -fsSL https://repos.influxdata.com/influxdata-archive.key | gpg --dearmor --yes -o /etc/apt/keyrings/influxdata-archive.gpg
echo "deb [signed-by=/etc/apt/keyrings/influxdata-archive.gpg] https://repos.influxdata.com/debian stable main" > /etc/apt/sources.list.d/influxdata.list
curl -fsSL https://apt.grafana.com/gpg.key | gpg --dearmor --yes -o /etc/apt/keyrings/grafana.gpg
echo "deb [signed-by=/etc/apt/keyrings/grafana.gpg] https://apt.grafana.com stable main" > /etc/apt/sources.list.d/grafana.list
apt-get update
apt-get install -y influxdb2 grafana
systemctl disable --now mosquitto influxdb grafana-server 2>/dev/null || true
echo "check:"; command -v mosquitto mosquitto_sub mosquitto_pub influxd; command -v grafana || command -v grafana-server

#!/usr/bin/env bash
# Real DELTA 2 session: prep (stack + subscriber), live (producer), finish (accounting).
# Someone should be at the device for live. See README.md. Usage: real_session.sh prep|live|finish NAME [N [FIRST]]
# SEED=1 enables HTTP seed. STALE=<seconds> sets the stale threshold (default 300).
# MAX_OUTAGE=<seconds> sets the continuous disconnect limit (default 120).
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
export PYTHONPATH=vpp-c2c
PY=.venv_g1/bin/python
STACK=vpp-c2c/ecoflow_ref/local_stack/stack.sh
export RUN_DIR="$PWD/run-real"
export MQTT_MODE=local MQTT_HOST=127.0.0.1 MQTT_PORT=18831
export MQTT_TOPIC_ROOT=solar/ MQTT_CLIENT_ID=ecoflow-ref-publisher
export STATION_ID=lab-delta2-01
unset ECOFLOW_REF_ALLOW_AWS
[[ $# -ge 2 && $# -le 4 ]] || { echo "usage: $0 prep|live|finish NAME [N [FIRST]]" >&2; exit 2; }
NAME="$2"; N="${3:-60}"; FIRST="${4:-${FIRST:-60}}"
[[ "$NAME" =~ ^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$ && "$N" =~ ^[0-9]+$ && "$FIRST" =~ ^[0-9]+$ ]] || exit 2
(( 10#$N >= 1 && 10#$N <= 1440 && 10#$FIRST >= 1 && 10#$FIRST <= 600 )) || exit 2
SEED_ARGS=()
STALE="${STALE:-300}"; [[ "$STALE" =~ ^[0-9]+$ ]] && (( 10#$STALE >= 1 && 10#$STALE <= 3600 )) || exit 2
MAX_OUTAGE="${MAX_OUTAGE:-120}"
[[ "$MAX_OUTAGE" =~ ^[0-9]{1,4}$ ]] && (( 10#$MAX_OUTAGE >= 1 && 10#$MAX_OUTAGE <= 1800 )) || exit 2
if [[ "${SEED:-0}" == 1 ]]; then SEED_ARGS=(--http-seed); fi
SESSION="$RUN_DIR/sessions/$NAME"
case "$1" in
  prep)
    # Refuse before starting or changing any local stack component.
    "$PY" -m ecoflow_ref.session_guard prep --port "$MQTT_PORT"
    test ! -e "$SESSION"
    bash "$STACK" start
    bash "$STACK" status
    ss -Hltn '( sport = :18831 or sport = :18086 or sport = :13000 )'
    # Recheck immediately before launching the subscriber.
    "$PY" -m ecoflow_ref.session_guard prep --port "$MQTT_PORT"
    mkdir -p "$SESSION"
    nohup "$PY" -m ecoflow_ref.subscriber --allow-real --run-dir "$RUN_DIR" \
      --ledger "$SESSION/ledger.sqlite" --log-file "$SESSION/subscriber.log" \
      >>"$SESSION/subscriber.console.log" 2>&1 &
    SUB_PID=$!
    # A failed prep must not leave the subscriber behind. Successful prep hands
    # ownership to the recorded PID and the later live/finish phases.
    cleanup_prep() {
      if [[ "${PREP_OK:-0}" != 1 ]]; then
        kill -TERM "$SUB_PID" 2>/dev/null || true
        wait "$SUB_PID" 2>/dev/null || true
      fi
    }
    trap cleanup_prep EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    echo "$SUB_PID" > "$SESSION/subscriber.pid"
    sleep 3
    grep -m1 'REAL-enabled subscriber start' "$SESSION/subscriber.log" | cut -c1-80
    PREP_OK=1
    ;;
  live)
    "$PY" -m ecoflow_ref.session_guard live --pid-file "$SESSION/subscriber.pid" \
      --ledger "$SESSION/ledger.sqlite"
    "$PY" -m ecoflow_ref.run_live --owner-go --client-id vpp-delta2-lab-01 \
      --run "$NAME" --count "$N" --interval-s 10 --run-dir "$RUN_DIR" \
      --outbox "$SESSION/outbox.sqlite" --log-file "$SESSION/producer.log" --first-data-timeout-s "$FIRST" --stale-after-s "$STALE" --max-outage-s "$MAX_OUTAGE" "${SEED_ARGS[@]}" \
      >>"$SESSION/producer.console.log" 2>&1
    ;;
  finish)
    if "$PY" -m ecoflow_ref.session_guard finish --pid-file "$SESSION/subscriber.pid" \
        --ledger "$SESSION/ledger.sqlite"; then
      kill -TERM "$(cat "$SESSION/subscriber.pid")" || true
      sleep 3
    else
      # Never signal an unverified PID. Account anyway only if the recorded subscriber
      # is gone (e.g. it died mid-run); a live unverified PID still refuses.
      SUB_PID="$(cat "$SESSION/subscriber.pid" 2>/dev/null || true)"
      if [[ ! "$SUB_PID" =~ ^[0-9]+$ ]] || kill -0 "$SUB_PID" 2>/dev/null; then exit 2; fi
      echo "recorded subscriber already exited; nothing signalled; accounting anyway" >&2
    fi
    ACCOUNT_STATUS=0
    "$PY" -m ecoflow_ref.soak_account --source real --run "$NAME" \
      --outbox "$SESSION/outbox.sqlite" --ledger "$SESSION/ledger.sqlite" \
      --interval-s 10 --planned "$N" --influx-config "$RUN_DIR/secrets/influx.json" \
      --json > "$SESSION/account.json" || ACCOUNT_STATUS=$?
    cat "$SESSION/account.json"
    echo "account_status=$ACCOUNT_STATUS (stack left running for the dashboard; stop with: RUN_DIR=$RUN_DIR bash $STACK stop)"
    exit "$ACCOUNT_STATUS"
    ;;
  *) echo "usage: $0 prep|live|finish NAME [N [FIRST]]"; exit 2 ;;
esac

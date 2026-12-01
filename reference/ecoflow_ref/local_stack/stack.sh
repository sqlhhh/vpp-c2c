#!/usr/bin/env bash
# Private local stack for the offline reference build (STEPS_7_PLUS.md section 3.8).
#
#   stack.sh start | stop | status | reset
#
# Starts its own copies of Mosquitto (127.0.0.1:18831), InfluxDB 2 (127.0.0.1:18086) and
# Grafana (127.0.0.1:13000). Nothing listens on another address and no phone-home option is on.
# Runtime data, logs, pid files and secrets live in RUN_DIR (default <work dir>/run).
# RUN_DIR must be <work dir>/run or <work dir>/run-* / run_*; anything else is refused.
# reset stops the stack and deletes only what is inside RUN_DIR.
# Secrets (run/secrets/, mode 600) are never printed. SIMULATED and opt-in REAL data use separate buckets; subscriber defaults to SIMULATED.
set -euo pipefail
set +m
umask 077

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
WORK_DIR="$(cd -- "$SCRIPT_DIR/../../.." && pwd -P)"
# Ubuntu installs mosquitto and grafana in /usr/sbin, which some shells leave off PATH.
SVC_PATH="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
export PATH="$PATH:/usr/local/sbin:/usr/sbin:/sbin"

SERVICES=(mosquitto influxd grafana)
declare -A PORT=([mosquitto]=18831 [influxd]=18086 [grafana]=13000)

die() { echo "stack.sh: $*" >&2; exit 1; }

resolve_run_dir() {
    local raw="${RUN_DIR:-$WORK_DIR/run}" abs
    abs="$(realpath -m -- "$raw")" || die "cannot resolve RUN_DIR"
    [[ "$abs" =~ ^[A-Za-z0-9_./-]+$ ]] || die "refusing RUN_DIR=$raw: only letters, digits and _ . / - are allowed"
    case "$abs" in
        "$WORK_DIR/run" | "$WORK_DIR"/run/* | "$WORK_DIR"/run-* | "$WORK_DIR"/run_*) ;;
        *) die "refusing RUN_DIR=$raw: it must be $WORK_DIR/run (or run-*/run_* inside the work dir)" ;;
    esac
    RUN_DIR="$abs"
    LOGS="$RUN_DIR/logs"
    PIDS="$RUN_DIR/pids"
    SECRETS="$RUN_DIR/secrets"
}

find_bin() {
    local name
    for name in "$@"; do
        if command -v "$name" >/dev/null 2>&1; then command -v "$name"; return 0; fi
    done
    return 1
}

pid_of() {
    # Prints the pid only if the pid file names a live process started from this RUN_DIR.
    local file="$PIDS/$1.pid" pid
    [[ -f "$file" ]] || return 1
    pid="$(<"$file")"
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    kill -0 "$pid" 2>/dev/null || return 1
    tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null | grep -qF -- "$RUN_DIR/" || return 1
    echo "$pid"
}

listening() {
    # True if something listens on 127.0.0.1:<port>.
    ss -Hltn "sport = :$1" 2>/dev/null | awk '{print $4}' | grep -qx "127.0.0.1:$1"
}

foreign_listener() {
    # True if <port> is also open on an address other than 127.0.0.1.
    ss -Hltn "sport = :$1" 2>/dev/null | awk '{print $4}' | grep -vqx "127.0.0.1:$1"
}

is_up() { pid_of "$1" >/dev/null && listening "${PORT[$1]}"; }

http_ok() {
    # http_ok <url> <json key> <expected value>: loopback GET with proxies ignored.
    python3 -I - "$@" <<'PY' >/dev/null 2>&1
import json, sys, urllib.request
url, key, want = sys.argv[1:4]
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
with opener.open(url, timeout=3) as resp:
    assert resp.status == 200 and json.loads(resp.read()).get(key) == want
PY
}

wait_for() {
    # wait_for <seconds> <command...>
    local deadline=$((SECONDS + $1)); shift
    until "$@"; do
        ((SECONDS < deadline)) || return 1
        sleep 0.5
    done
}

new_secret_file() {
    [[ -s "$1" ]] && return 0
    python3 -I - "$1" <<'PY'
import os, secrets, sys
fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
os.write(fd, secrets.token_urlsafe(32).encode("ascii"))
os.close(fd)
PY
}

render() {
    # render <template> <output>: replace @RUN_DIR@ and @STACK_DIR@.
    local text
    text="$(<"$1")"
    text="${text//@RUN_DIR@/"$RUN_DIR"}"
    text="${text//@STACK_DIR@/"$SCRIPT_DIR"}"
    printf '%s\n' "$text" >"$2"
}

launch() {
    # launch <name> <cwd> <program> [args...]: own session, clean environment, pid file.
    local name="$1" cwd="$2"; shift 2
    local token="" pid svc_home="$RUN_DIR/home" svc_path="$SVC_PATH" var
    if [[ "$name" == grafana ]]; then
        token="$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["token"], end="")' \
            "$SECRETS/influx.json")" || die "cannot read run/secrets/influx.json"
    fi
    (
        cd -- "$cwd"
        # Drop every inherited variable (proxies, GF_*, INFLUXD_*, RUN_DIR), then set a minimal
        # environment. Only locals of this function are used after this line.
        for var in $(compgen -e); do unset "$var" 2>/dev/null || true; done
        export PATH="$svc_path" HOME="$svc_home" LANG=C.UTF-8 TZ=UTC
        if [[ -n "$token" ]]; then export INFLUX_TOKEN="$token"; fi
        exec setsid "$@"
    ) >>"$LOGS/$name.console.log" 2>&1 </dev/null &
    pid=$!
    echo "$pid" >"$PIDS/$name.pid"
    sleep 0.3
    pid_of "$name" >/dev/null || die "$name did not stay up; see $LOGS/$name.console.log"
}

prepare_dirs() {
    mkdir -p "$RUN_DIR" "$LOGS" "$PIDS" "$SECRETS" "$RUN_DIR/home" "$RUN_DIR/mosquitto" \
        "$RUN_DIR/influx/engine" "$RUN_DIR/grafana/data" "$RUN_DIR/grafana/plugins"
    chmod 700 "$RUN_DIR" "$SECRETS"
}

start_mosquitto() {
    is_up mosquitto && { echo "mosquitto: already up"; return 0; }
    listening "${PORT[mosquitto]}" && die "127.0.0.1:${PORT[mosquitto]} is used by another process"
    local bin; bin="$(find_bin mosquitto)" || die "mosquitto not found (gate G2)"
    render "$SCRIPT_DIR/mosquitto.conf.template" "$RUN_DIR/mosquitto/mosquitto.conf"
    launch mosquitto "$RUN_DIR/mosquitto" "$bin" -c "$RUN_DIR/mosquitto/mosquitto.conf"
    wait_for 15 listening "${PORT[mosquitto]}" || die "mosquitto did not listen; see $LOGS/mosquitto.log"
    echo "mosquitto: started"
}

start_influxd() {
    if is_up influxd; then
        echo "influxd: already up"
    else
        listening "${PORT[influxd]}" && die "127.0.0.1:${PORT[influxd]} is used by another process"
        local bin; bin="$(find_bin influxd)" || die "influxd not found (gate G2)"
        launch influxd "$RUN_DIR/influx" "$bin" \
            --reporting-disabled \
            --http-bind-address "127.0.0.1:${PORT[influxd]}" \
            --bolt-path "$RUN_DIR/influx/influxd.bolt" \
            --engine-path "$RUN_DIR/influx/engine" \
            --sqlite-path "$RUN_DIR/influx/influxd.sqlite" \
            --use-hashed-tokens \
            --pprof-disabled
        wait_for 60 http_ok "http://127.0.0.1:${PORT[influxd]}/health" status pass \
            || die "influxd /health did not pass; see $LOGS/influxd.console.log"
        echo "influxd: started"
    fi
    python3 -I "$SCRIPT_DIR/influx_setup.py" --run-dir "$RUN_DIR" \
        --url "http://127.0.0.1:${PORT[influxd]}" || die "influx_setup.py failed"
}

start_grafana() {
    is_up grafana && { echo "grafana: already up"; return 0; }
    listening "${PORT[grafana]}" && die "127.0.0.1:${PORT[grafana]} is used by another process"
    local bin args home="${GRAFANA_HOME:-/usr/share/grafana}"
    [[ -f "$home/conf/defaults.ini" ]] || die "Grafana home $home/conf/defaults.ini not found"
    if bin="$(find_bin grafana)"; then
        args=(server)
    else
        bin="$(find_bin grafana-server)" || die "grafana not found (gate G2)"
        args=()
    fi
    new_secret_file "$SECRETS/grafana_admin_password"
    new_secret_file "$SECRETS/grafana_secret_key"
    render "$SCRIPT_DIR/grafana.ini.template" "$RUN_DIR/grafana/grafana.ini"
    rm -rf -- "$RUN_DIR/grafana/provisioning"
    mkdir -p "$RUN_DIR/grafana/provisioning"/{datasources,dashboards,plugins,alerting}
    local src rel
    while IFS= read -r -d '' src; do
        rel="${src#"$SCRIPT_DIR/grafana/provisioning/"}"
        mkdir -p "$(dirname -- "$RUN_DIR/grafana/provisioning/$rel")"
        render "$src" "$RUN_DIR/grafana/provisioning/$rel"
    done < <(find "$SCRIPT_DIR/grafana/provisioning" -type f \( -name '*.yaml' -o -name '*.yml' \) -print0)
    launch grafana "$RUN_DIR/grafana" "$bin" "${args[@]}" \
        --homepath "$home" --config "$RUN_DIR/grafana/grafana.ini"
    wait_for 120 http_ok "http://127.0.0.1:${PORT[grafana]}/api/health" database ok \
        || die "grafana /api/health did not answer; see $LOGS/grafana.log"
    echo "grafana: started"
}

stop_service() {
    local name="$1" pid i
    if pid="$(pid_of "$name")"; then
        kill -TERM -- "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null || true
        for ((i = 0; i < 60; i++)); do
            kill -0 "$pid" 2>/dev/null || break
            sleep 0.5
        done
        if kill -0 "$pid" 2>/dev/null; then
            kill -KILL -- "-$pid" 2>/dev/null || kill -KILL "$pid" 2>/dev/null || true
        fi
        echo "$name: stopped"
    fi
    rm -f -- "$PIDS/$name.pid"
}

sweep() {
    # Any stack process left that still names RUN_DIR (for example a Grafana plugin child).
    local pid comm exe
    for pid in $(pgrep -f -- "$RUN_DIR/" || true); do
        [[ "$pid" == "$$" ]] && continue
        comm="$(cat "/proc/$pid/comm" 2>/dev/null || true)"
        exe="$(readlink "/proc/$pid/exe" 2>/dev/null || true)"
        case "$comm:$exe" in
            mosquitto:* | influxd:* | grafana*:* | *:"$RUN_DIR"/*)
                kill -KILL "$pid" 2>/dev/null || true
                echo "stack.sh: killed leftover $comm ($pid)" ;;
            *) echo "stack.sh: note: process $pid ($comm) names RUN_DIR; not a stack service, left alone" ;;
        esac
    done
    return 0
}

cmd_status() {
    local name state note
    for name in "${SERVICES[@]}"; do
        state=down; note=""
        if is_up "$name"; then
            state=up
        elif pid_of "$name" >/dev/null; then
            note=" (process running, port not listening)"
        elif listening "${PORT[$name]}"; then
            note=" (port held by a process not started from this RUN_DIR)"
        fi
        if foreign_listener "${PORT[$name]}"; then
            note+=" (WARNING: port also open on a non-loopback address)"
        fi
        printf '%-9s %-4s 127.0.0.1:%s%s\n' "$name" "$state" "${PORT[$name]}" "$note"
    done
}

cmd_start() {
    prepare_dirs
    start_mosquitto
    start_influxd
    start_grafana
    cmd_status
}

cmd_stop() {
    [[ -d "$RUN_DIR" ]] || { cmd_status; return 0; }
    local i
    for ((i = ${#SERVICES[@]} - 1; i >= 0; i--)); do stop_service "${SERVICES[$i]}"; done
    sweep
    cmd_status
}

cmd_reset() {
    [[ -d "$RUN_DIR" ]] || { echo "reset: $RUN_DIR does not exist; nothing to delete"; return 0; }
    cmd_stop >/dev/null
    find "$RUN_DIR" -mindepth 1 -maxdepth 1 -exec rm -rf --one-file-system -- {} +
    echo "reset: emptied $RUN_DIR (data, logs, pids and secrets deleted)"
}

main() {
    local cmd="${1:-}"
    case "$cmd" in
        start | stop | status | reset) ;;
        *) echo "usage: stack.sh start|stop|status|reset" >&2; exit 2 ;;
    esac
    resolve_run_dir
    "cmd_$cmd"
}

main "$@"

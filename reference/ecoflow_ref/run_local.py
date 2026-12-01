"""Producer CLI: simulator -> outbox -> publisher -> local broker (step 14). SIMULATED only.

    PYTHONPATH=vpp-c2c python -m ecoflow_ref.run_local --scenario charge --run NAME \
        --count 12 --interval-s 10 [--start now|YYYY-MM-DDTHH:MM:SSZ] [--seed 0]

Real-time replay: payload ``i`` has the synthetic ``received_at = start + i * interval_s``
and is released (enqueued to the outbox) when the wall clock reaches that time.
After each release the outbox is drained through one ``Publisher``. A failed drain
(no PUBACK, no connection) backs off 1, 2, 4 ... 30 s; releases keep their times.

Resume: the run's settings and start time are saved in ``<run-dir>/runs/<run>.json``
when the run is first created. Running the same ``--run`` again reuses that start, so
``simulate`` gives the same envelopes and the same sample_ids; payloads whose time has
passed are released at once, and the outbox answers ``duplicate`` for those already stored.
``--start now`` on an existing run means "keep the saved start". A different explicit
start, scenario, seed, interval or station is refused, and so is a run saved by
another simulator generation (files without one predate the 2026-11-23 battery
extension): its payloads and sample_ids differ, so resuming would enqueue the
already released acquisitions again under new IDs.

The command ends when every payload is released and the outbox has no pending row,
or exits 3 if ``--drain-timeout-s`` passes first (rows stay pending for a later run).
SIGTERM/SIGINT stop it cleanly; nothing is lost because pending rows stay in the outbox.
"""

import argparse
import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from .normalizer import format_utc, parse_utc
from .outbox import Outbox
from .publisher import Publisher, PublisherConfig
from .simulator import DEFAULT_STATION_ID, GENERATION, SCENARIOS, simulate

log = logging.getLogger("ecoflow_ref.run_local")
MAX_BACKOFF_S = 30.0
_RUN_KEYS = ("scenario", "seed", "interval_s", "station_id", "simulator_generation")


def utc_now():
    return datetime.now(timezone.utc)


def resolve_start(text, now=None):
    """``now`` -> current UTC time floored to the second, else a contract timestamp."""
    if text == "now":
        return format_utc((now or utc_now()).replace(microsecond=0))
    if parse_utc(text) is None:
        raise ValueError("--start must be 'now' or YYYY-MM-DDTHH:MM:SSZ")
    return text


def load_or_create_run(path, run, scenario, seed, interval_s, station_id, start_arg, count, now=None):
    """Return the saved run settings, creating ``path`` the first time. Raises ValueError on mismatch."""
    path = Path(path)
    wanted = {"scenario": scenario, "seed": seed, "interval_s": interval_s, "station_id": station_id,
              "simulator_generation": GENERATION}
    if path.exists():
        saved = json.loads(path.read_text(encoding="utf-8"))
        diff = [key for key in _RUN_KEYS if saved.get(key) != wanted[key]]
        if diff:
            raise ValueError(f"run {run!r} already exists with other {', '.join(diff)}; use a new --run")
        if start_arg != "now" and start_arg != saved["start"]:
            raise ValueError(f"run {run!r} already started at {saved['start']}; --start differs")
        return saved, False
    state = {"label": "SIMULATED", "run": run, **wanted, "start": resolve_start(start_arg, now),
             "count": count, "created_at": format_utc((now or utc_now()).replace(microsecond=0))}
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)
    return state, True


class Producer:
    def __init__(self, envelopes, run, outbox, publisher, timeout_s=5.0,
                 clock=time.monotonic, wall=utc_now, sleep=time.sleep):
        self.envelopes = envelopes
        self.run = run
        self.outbox = outbox
        self.publisher = publisher
        self.timeout_s = timeout_s
        self.clock, self.wall, self.sleep = clock, wall, sleep
        self.release_at = [parse_utc(env["received_at"]) for env in envelopes]
        self.released = 0
        self.states = {}
        self._stop = False

    def request_stop(self, signum=None, frame=None):
        self._stop = True

    def release_due(self):
        now = self.wall()
        while self.released < len(self.envelopes) and self.release_at[self.released] <= now:
            env = self.envelopes[self.released]
            result = self.outbox.enqueue(env, self.run)
            self.states[result.state] = self.states.get(result.state, 0) + 1
            log.info("release %d/%d %s -> %s%s", self.released + 1, len(self.envelopes),
                     env.get("sample_id"), result.state, f" ({result.code})" if result.code else "")
            self.released += 1

    def run_until_drained(self, drain_timeout_s=120.0):
        """Release on time and drain with backoff. Returns 0 (drained), 3 (timeout) or 4 (stopped)."""
        backoff = 0.0
        next_drain = self.clock()
        deadline = None
        while not self._stop:
            self.release_due()
            pending = self.outbox.counts()["pending"]
            if pending and self.clock() >= next_drain:
                report = self.outbox.drain(self.publisher, timeout_s=self.timeout_s)
                pending = report.remaining
                if report.failed:
                    backoff = min(MAX_BACKOFF_S, backoff * 2 or 1.0)
                    next_drain = self.clock() + backoff
                    log.warning("drain stopped (acked %d, %d pending); back off %.0f s",
                                report.acked, pending, backoff)
                else:
                    backoff = 0.0
                    if report.acked:
                        log.info("drain acked %d, %d pending", report.acked, pending)
            if self.released == len(self.envelopes):
                if pending == 0:
                    return 0
                deadline = deadline or self.clock() + drain_timeout_s
                if self.clock() >= deadline:
                    log.error("drain timeout: %d rows still pending (kept in the outbox)", pending)
                    return 3
            waits = [0.5]
            if self.released < len(self.envelopes):
                waits.append((self.release_at[self.released] - self.wall()).total_seconds())
            if pending:
                waits.append(next_drain - self.clock())
            self.sleep(max(0.05, min(waits)))
        log.warning("stopped by signal; %d of %d released", self.released, len(self.envelopes))
        return 4


def main(argv=None):
    parser = argparse.ArgumentParser(prog="python -m ecoflow_ref.run_local",
                                     description="Replay SIMULATED envelopes in real time through the outbox.")
    parser.add_argument("--scenario", required=True, choices=SCENARIOS)
    parser.add_argument("--run", required=True)
    parser.add_argument("--count", type=int, required=True)
    parser.add_argument("--interval-s", type=int, required=True)
    parser.add_argument("--start", default="now", help="now (default) or YYYY-MM-DDTHH:MM:SSZ")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--run-dir", default="run")
    parser.add_argument("--outbox", default=None, help="default <run-dir>/outbox.sqlite")
    parser.add_argument("--timeout-s", type=float, default=5.0, help="CONNACK/PUBACK wait")
    parser.add_argument("--drain-timeout-s", type=float, default=120.0)
    parser.add_argument("--log-file", default=None)
    args = parser.parse_args(argv)
    if not args.run or "/" in args.run or args.run.startswith("."):
        parser.error("--run must be a plain name")

    handlers = [logging.StreamHandler(sys.stderr)]  # with --log-file, stderr keeps only crashes
    if args.log_file:
        Path(args.log_file).parent.mkdir(parents=True, exist_ok=True)
        handlers = [logging.FileHandler(args.log_file, encoding="utf-8")]
    logging.basicConfig(level=logging.INFO, handlers=handlers,
                        format="%(asctime)s %(levelname)s run_local %(message)s")

    config = PublisherConfig.from_env()
    run_dir = Path(args.run_dir)
    try:
        state, created = load_or_create_run(run_dir / "runs" / f"{args.run}.json", args.run,
                                            args.scenario, args.seed, args.interval_s,
                                            config.station_id, args.start, args.count)
        envelopes = simulate(args.scenario, args.run, seed=args.seed, count=args.count,
                             station_id=config.station_id, start=state["start"],
                             interval_s=args.interval_s)
    except ValueError as exc:
        parser.error(str(exc))
    log.info("SIMULATED run %s (%s): scenario %s, count %d, interval %d s, start %s, broker %s:%d",
             args.run, "new" if created else "resumed", args.scenario, args.count, args.interval_s,
             state["start"], config.host, config.port)

    outbox = Outbox(args.outbox or str(run_dir / "outbox.sqlite"))
    publisher = Publisher(config)
    producer = Producer(envelopes, args.run, outbox, publisher, timeout_s=args.timeout_s)
    signal.signal(signal.SIGTERM, producer.request_stop)
    signal.signal(signal.SIGINT, producer.request_stop)
    try:
        if not publisher.connect(timeout_s=args.timeout_s):
            log.warning("broker not connected yet; the client keeps retrying and drains back off")
        code = producer.run_until_drained(args.drain_timeout_s)
        log.info("releases %s; outbox counts for run %s: %s", producer.states, args.run,
                 json.dumps(outbox.counts(args.run), sort_keys=True))
    finally:
        publisher.close()
        outbox.close()
    log.info("done, exit %d", code)
    return code


if __name__ == "__main__":
    sys.exit(main())

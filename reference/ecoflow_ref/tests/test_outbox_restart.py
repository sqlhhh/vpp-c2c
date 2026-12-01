"""SIMULATED - offline reference build, not a real device run.

Step 10: real interpreter exits, durable fake-broker receipts and coordinated
processes. No network, production test hooks or files outside temporary dirs.
Run this file with --child only through the test harness below.
"""

import copy
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from collections import Counter
from pathlib import Path

_PACKAGE_PARENT = str(Path(__file__).resolve().parents[2])  # .../vpp-c2c
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)

from ecoflow_ref.common import Outcome, PublishResult, canonical_json, content_sha256
from ecoflow_ref.normalizer import normalize
from ecoflow_ref.outbox import Outbox, OutboxConflict, OutboxError
from ecoflow_ref.simulator import simulate

NOTICE = b"SIMULATED - offline reference build, not a real device run.\n"
CRASH = 73
RUN = "step10-restart"


def wait_for(path):
    deadline = time.monotonic() + 8
    while not path.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"handshake timed out: {path.name}")
        time.sleep(0.01)


class DiskPublisher:
    """A fake broker's durable byte log, separate from the outbox transaction."""

    def __init__(self, receipt, crash=None, rendezvous=None, outcome=Outcome.ACKED):
        self.receipt = receipt
        self.crash = crash
        self.rendezvous = rendezvous
        self.outcome = outcome

    def publish(self, record, timeout_s):
        if self.crash == "before":
            os._exit(CRASH)
        with self.receipt.open("ab") as stream:
            stream.write(canonical_json(record) + b"\n")
            stream.flush()
            os.fsync(stream.fileno())
        if self.crash == "after":
            os._exit(CRASH)
        if self.rendezvous is not None:
            self.rendezvous.with_suffix(".ready").touch()
            wait_for(self.rendezvous.with_suffix(".release"))
        return PublishResult(self.outcome, record["sample_id"])


def child(mode, directory, name):
    root = Path(directory)
    envelopes = json.loads((root / "envelopes.json").read_text())
    receipt = root / (name + ".jsonl")
    rendezvous = root / name
    with Outbox(root / "outbox.sqlite") as box:
        if mode in ("before", "after", "batch", "seed"):
            for index, env in enumerate(envelopes):
                if mode == "batch" and index == 3:
                    # SQLite's own trace API stops the fourth enqueue after its
                    # INSERT but before COMMIT executes. No outbox code changes.
                    def crash_before_commit(sql):
                        if sql == "COMMIT":
                            os._exit(CRASH)
                    box._conn.set_trace_callback(crash_before_commit)
                box.enqueue(env, RUN)
            if mode == "seed":
                os._exit(CRASH)
        if mode == "lock":
            rendezvous.with_suffix(".ready").touch()
            wait_for(rendezvous.with_suffix(".release"))
            start = time.monotonic()
            try:
                result = box.enqueue(envelopes[0], RUN)
            except sqlite3.OperationalError as exc:
                print(json.dumps({"error": str(exc), "elapsed": time.monotonic() - start}))
            else:
                print(json.dumps({"state": result.state, "elapsed": time.monotonic() - start}))
            return
        publisher = DiskPublisher(
            receipt, crash=mode if mode in ("before", "after") else None,
            rendezvous=rendezvous if mode == "race" else None,
            outcome=Outcome.TIMEOUT if mode == "timeout" else Outcome.ACKED)
        report = box.drain(publisher, max_items=1 if mode == "race" else None)
        print(json.dumps(report.__dict__))


class OutboxRestartTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="ecoflow_restart_")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "outbox.sqlite"
        self.envelopes = simulate("charge", RUN, seed=10, count=8)
        self.save_envelopes()

    def save_envelopes(self):
        (self.root / "envelopes.json").write_bytes(canonical_json(self.envelopes))

    def start(self, mode, name=None):
        name = name or mode
        receipt = self.root / (name + ".jsonl")
        if not receipt.exists():
            receipt.write_bytes(NOTICE)
        proc = subprocess.Popen(
            [sys.executable, "-B", str(Path(__file__).resolve()),
             "--child", mode, str(self.root), name], cwd=self.root,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

        def cleanup():
            if proc.poll() is None:
                proc.kill()
            proc.communicate(timeout=3)
        self.addCleanup(cleanup)
        return proc

    def finish(self, proc, expected=0):
        stdout, stderr = proc.communicate(timeout=10)
        self.assertEqual(proc.returncode, expected, stderr)
        self.assertEqual(stderr, "")
        return json.loads(stdout) if stdout else None

    def run_child(self, mode, name=None, expected=0):
        return self.finish(self.start(mode, name), expected)

    def receipts(self, name):
        lines = (self.root / (name + ".jsonl")).read_bytes().splitlines(keepends=True)
        self.assertEqual(lines[0], NOTICE)
        return [line[:-1] for line in lines[1:]]

    def ids(self, messages):
        return [json.loads(message)["sample_id"] for message in messages]

    def rows(self):
        with Outbox(self.path) as box:
            return [box.get(env["sample_id"]) for env in self.envelopes]

    def assert_complete(self, row, env):
        self.assertIsNotNone(row)
        self.assertEqual(row["run"], RUN)
        self.assertEqual(row["envelope_json"].encode(), canonical_json(env))
        self.assertEqual(row["envelope_sha256"], content_sha256(env))
        record = normalize(env)
        self.assertEqual(row["record_json"].encode(), canonical_json(record))
        self.assertEqual(row["record_sha256"], content_sha256(record))
        self.assertTrue(row["enqueued_at"])
        self.assertTrue(row["updated_at"])
        self.assertEqual((row["state"], row["attempts"], row["last_outcome"]),
                         ("pending", 0, None))

    def test_crash_after_commit_before_publish(self):
        self.run_child("before", expected=CRASH)
        self.assertEqual(self.receipts("before"), [])
        for row, env in zip(self.rows(), self.envelopes):
            self.assert_complete(row, env)
        self.assertEqual(self.run_child("drain"), {"acked": 8, "failed": 0, "remaining": 0})
        self.assertEqual(Counter(self.ids(self.receipts("drain"))),
                         Counter(env["sample_id"] for env in self.envelopes))
        self.assertEqual(self.run_child("drain", "again")["acked"], 0)
        self.assertEqual(self.receipts("again"), [])

    def test_crash_after_broker_receipt_replays_identical_bytes(self):
        self.run_child("after", expected=CRASH)
        first = self.receipts("after")
        self.assertEqual(len(first), 1)
        row = self.rows()[0]
        self.assertEqual((row["state"], row["attempts"]), ("pending", 0))
        self.assertEqual(first[0], row["record_json"].encode())
        self.assertEqual(self.run_child("drain")["acked"], 8)
        replay = self.receipts("drain")
        self.assertEqual(replay[0], first[0])
        counts = Counter(self.ids(first + replay))
        self.assertEqual(counts, Counter({env["sample_id"]: 2 if i == 0 else 1
                                         for i, env in enumerate(self.envelopes)}))
        self.assertEqual(len(counts), len(self.envelopes))

    def test_crash_during_enqueue_batch_rolls_back_incomplete_row(self):
        self.run_child("batch", expected=CRASH)
        rows = self.rows()
        for i, (row, env) in enumerate(zip(rows, self.envelopes)):
            if i < 3:
                self.assert_complete(row, env)
            else:
                self.assertIsNone(row)
        conn = sqlite3.connect(self.path)
        try:
            self.assertEqual(conn.execute("PRAGMA integrity_check").fetchall(), [("ok",)])
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM outbox").fetchone()[0], 3)
        finally:
            conn.close()
        self.assertEqual(self.run_child("drain"), {"acked": 3, "failed": 0, "remaining": 0})
        self.assertEqual(self.ids(self.receipts("drain")),
                         [env["sample_id"] for env in self.envelopes[:3]])

    def test_two_drainers_ack_each_row_only_once(self):
        self.envelopes = self.envelopes[:1]
        self.save_envelopes()
        self.run_child("seed", expected=CRASH)
        first = self.start("race", "one")
        second = self.start("race", "two")
        for name in ("one", "two"):
            wait_for(self.root / (name + ".ready"))
        # Both have selected and delivered the same pending row. Only now allow ACKs.
        for name in ("one", "two"):
            (self.root / (name + ".release")).touch()
        reports = [self.finish(first), self.finish(second)]
        self.assertEqual(sorted(report["acked"] for report in reports), [0, 1])
        self.assertTrue(all(report["failed"] == report["remaining"] == 0 for report in reports))
        self.assertEqual(self.receipts("one"), self.receipts("two"))
        self.assertEqual(len(self.receipts("one")), 1)
        row = self.rows()[0]
        self.assertEqual((row["state"], row["attempts"], row["last_outcome"]),
                         ("acked", 1, "acked"))

    def lock_case(self, release):
        proc = self.start("lock")
        wait_for(self.root / "lock.ready")  # open completed before we acquire the lock
        conn = sqlite3.connect(self.path, isolation_level=None)
        self.addCleanup(conn.close)
        conn.execute("BEGIN IMMEDIATE")
        try:
            (self.root / "lock.release").touch()
            if release:
                # A short held lock exercises the normal successful wait path.
                time.sleep(0.2)
                conn.execute("COMMIT")
            result = self.finish(proc)
        finally:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
        return result

    def test_lock_wait_succeeds_when_writer_releases(self):
        result = self.lock_case(release=True)
        self.assertEqual(result["state"], "pending")
        self.assert_complete(self.rows()[0], self.envelopes[0])

    def test_lock_wait_timeout_is_clear_and_keeps_data(self):
        result = self.lock_case(release=False)
        self.assertEqual(result["error"], "database is locked")
        self.assertGreaterEqual(result["elapsed"], 4.5)
        self.assertLess(result["elapsed"], 8)
        self.assertEqual(self.rows(), [None] * len(self.envelopes))
        # Once unlocked the same acquisition is accepted without loss.
        with Outbox(self.path) as box:
            self.assertEqual(box.enqueue(self.envelopes[0], RUN).state, "pending")

    def test_garbage_file_open_raises_without_replacing_bytes(self):
        garbage = b"this is not a SQLite outbox\x00" * 200
        self.path.write_bytes(garbage)
        for _ in range(2):
            with self.assertRaisesRegex(OutboxError, "cannot open outbox.*not a database"):
                Outbox(self.path)
            self.assertEqual(self.path.read_bytes(), garbage)

    def test_conflict_and_duplicate_survive_restart(self):
        self.run_child("seed", expected=CRASH)
        for state in ("pending", "acked"):
            with self.subTest(state=state), Outbox(self.path) as box:
                env = self.envelopes[0]
                original, counts = box.get(env["sample_id"]), box.counts()
                self.assertEqual(original["state"], state)
                self.assertEqual(box.enqueue(env, RUN).state, "duplicate")
                for value in (999, -1):  # valid and rejected conflicting content
                    changed = copy.deepcopy(env)
                    changed["data"]["pd.wattsInSum"] = value
                    with self.assertRaises(OutboxConflict):
                        box.enqueue(changed, RUN)
                self.assertEqual(box.get(env["sample_id"]), original)
                self.assertEqual(box.counts(), counts)
            self.run_child("drain", state)

    def test_pending_order_survives_failed_drain_and_restart(self):
        self.envelopes = [self.envelopes[i] for i in (6, 1, 7, 0, 5, 2, 4, 3)]
        self.save_envelopes()
        ids = [env["sample_id"] for env in self.envelopes]
        self.assertNotEqual(ids, sorted(ids))
        self.run_child("seed", expected=CRASH)
        self.assertEqual(self.run_child("timeout"), {"acked": 0, "failed": 1, "remaining": 8})
        self.assertEqual(self.run_child("drain"), {"acked": 8, "failed": 0, "remaining": 0})
        self.assertEqual(self.ids(self.receipts("timeout") + self.receipts("drain")),
                         ids[:1] + ids)
        self.assertEqual([row["attempts"] for row in self.rows()], [2] + [1] * 7)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--child":
        child(*sys.argv[2:])
    else:
        unittest.main()

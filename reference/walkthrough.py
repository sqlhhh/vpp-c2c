"""Replay a simulated mapping and inspect two recorded DELTA 2 sessions offline."""
import csv
import json
from pathlib import Path

from ecoflow_ref.normalizer import normalize


REFERENCE = Path(__file__).resolve().parent
EVIDENCE = REFERENCE.parent / "docs" / "evidence"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def main():
    fixture = read_json(REFERENCE / "ecoflow_ref/tests/fixtures/contract/01_charging.json")
    record = normalize(fixture["input"])
    print("SIMULATED | Translate a vendor reading")
    print(f"inv.inputWatts -> ac_input_w = {record['ac_input_w']} W")
    print(f"inv.outputWatts -> ac_output_w = {record['ac_output_w']} W")
    print(f"Battery charge = {record['quality']['battery_soc_pct']['status']}")
    if record != fixture["expected"]:
        raise SystemExit("The normalized record differs from the fixture.")

    print("\nREAL | Follow AC output during the recorded off/on drill (UTC)")
    with (EVIDENCE / "drill-20261129-03_readings.csv").open(newline="", encoding="utf-8") as stream:
        drill = {row["received_at_utc"]: row for row in csv.DictReader(stream)}
    for time in ("01:15:10", "01:15:50", "01:18:10", "01:18:20", "01:19:10", "01:19:20"):
        row = drill[f"2026-11-30T{time}Z"]
        value = row["ac_output_w"]
        display = f"{value} W" if value else "withheld"
        print(f"{time}  {display:>8}  quality={row['ac_output_w_status']}")

    print("\nREAL | Reconcile the separate one-hour run")
    account = read_json(EVIDENCE / "soak-20261129-01_account.json")
    with (EVIDENCE / "soak-20261129-01_readings.csv").open(newline="", encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    counts = account["counts"]
    for key in ("produced", "acked", "stored", "influx_distinct"):
        print(f"{key:>14}  {counts[key]}")
    ids = {row["sample_id"] for row in rows}
    print(f"Unique sample IDs in the exported readings: {len(ids)}")
    if not (account["status"] == "PASS" and len(ids) == len(rows) == account["planned"]
            and all(counts[key] == len(ids) for key in ("produced", "acked", "stored", "influx_distinct"))):
        raise SystemExit("The readings and accounting receipt disagree.")
    print("The exported readings agree with the archived receipt.")


if __name__ == "__main__":
    main()

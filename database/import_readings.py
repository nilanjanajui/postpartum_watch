"""Load readings.csv. Run after database.import_data. Safe to run more than once."""
import uuid
from collections import Counter
from decimal import Decimal, InvalidOperation

from sqlalchemy import text

from database.connection import engine
from database.import_data import bulk_insert, clean, dhaka, read, save_raw


def number(value):
    """Text to Decimal. Empty text means 'no value' (None). Junk raises ValueError."""
    value = value.strip()
    if not value:
        return None
    try:
        result = Decimal(value)
    except InvalidOperation:
        raise ValueError("not a number")
    if not result.is_finite():
        raise ValueError("not finite")
    return result


def out_of_range(value, low, high):
    return value is not None and not (low <= value <= high)


def attempts(conn, name, items):
    """Record every refused row, with its outcome and reason, in ingestion_attempts."""
    bulk_insert(conn, "ingestion_attempts", [
        {"claimed_device_id": r.get("device_id"), "payload": clean(r),
         "source_file": name + ".csv", "source_row": n,
         "outcome": outcome, "reason": why}
        for n, r, outcome, why in items
    ])


def judge_reading(r, known, seen):
    """Decide one row. Returns (outcome, reason, row to insert or None).
    Never looks at the dataset's own reading_status or duplicate_of columns."""
    if r["device_id"] not in known:
        return "unregistered", "device is not registered", None
    revoked_at, mother = known[r["device_id"]]
    try:
        record_id = uuid.UUID(r["record_id"])
        when = dhaka(r["timestamp"])
        temp = number(r["temp_c"])
        spo2 = number(r["spo2_pct"])
        motion = number(r["motion_level"])
        pulse = int(r["pulse_bpm"]) if r["pulse_bpm"].strip() else None
        offline = {"True": True, "False": False}[r["queued_offline"]]
    except (ValueError, TypeError, KeyError):
        return "invalid", "unreadable field", None
    if when is None:
        return "invalid", "missing time", None
    if revoked_at is not None and when >= revoked_at:
        return "revoked", "reading is from or after the device's revocation", None
    if r["mother_id"] != mother:
        return "invalid", "mother does not match the device's assignment", None
    if r["signal_quality"] not in ("good", "moderate", "poor"):
        return "invalid", "unknown signal_quality", None
    if temp is None and pulse is None and spo2 is None:
        return "invalid", "no temperature, pulse or spo2", None
    if out_of_range(temp, 25, 45):
        return "invalid", "temperature outside 25-45", None
    if out_of_range(pulse, 20, 250):
        return "invalid", "pulse outside 20-250", None
    if out_of_range(spo2, 50, 100):
        return "invalid", "spo2 outside 50-100", None
    if motion is not None and motion < 0:
        return "invalid", "negative motion_level", None
    row = {
        "device_id": r["device_id"], "record_id": record_id,
        "mother_id": r["mother_id"], "measured_at": when,
        "temp_c": temp, "pulse_bpm": pulse, "spo2_pct": spo2,
        "motion_level": motion, "signal_quality": r["signal_quality"],
        "queued_offline": offline,
    }
    values = tuple(v for k, v in row.items() if k not in ("device_id", "record_id"))
    key = (r["device_id"], record_id)
    if key not in seen:
        seen[key] = values
        return "accepted", None, row
    if seen[key] == values:
        return "duplicate", "same device and record_id, same values", None
    return "conflict", "same device and record_id, different values", None


def load_readings(conn):
    df = read("readings")
    save_raw(conn, "readings", df)
    # Each registered device with its revocation time and current mother.
    known = {
        d: (revoked_at, mother)
        for d, revoked_at, mother in conn.execute(text(
            "SELECT d.device_id, d.revoked_at, a.mother_id FROM devices d "
            "JOIN device_assignments a ON a.device_id = d.device_id "
            "AND a.unassigned_at IS NULL"))
    }
    seen, good, refused, compare = {}, [], [], Counter()
    for i, r in enumerate(df.to_dict("records")):
        outcome, why, row = judge_reading(r, known, seen)
        compare[(outcome, r["reading_status"])] += 1
        if row is not None:
            good.append(row)
        else:
            refused.append((i + 2, r, outcome, why))
    bulk_insert(conn, "readings", good)
    attempts(conn, "readings", refused)
    print(f"readings: {len(good)} passed checks, {len(refused)} refused")
    print("importer's decision vs the dataset's own label (number of rows):")
    for (mine, label), n in sorted(compare.items()):
        print(f"  {mine:12} | label: {label:24} | {n}")


def main():
    with engine.begin() as conn:       # one transaction: all or nothing
        load_readings(conn)
        for table in ("readings", "raw_rows", "ingestion_attempts"):
            n = conn.execute(text(f"SELECT count(*) FROM {table}")).scalar()
            print(f"in database: {table} = {n}")


if __name__ == "__main__":
    main()
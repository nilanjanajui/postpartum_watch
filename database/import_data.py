"""Load the synthetic CSVs into the database. Safe to run more than once."""
import hashlib
from datetime import date

import pandas as pd
from sqlalchemy import MetaData, text
from sqlalchemy.dialects.postgresql import insert

from database.connection import engine

DATA = "dataset/synthetic_data/"
SECRET_COLUMNS = {"device_token", "presented_token"}   # never copied anywhere

meta = MetaData()
meta.reflect(bind=engine)          # reads the table layouts from the database
T = meta.tables


def read(name):
    # Everything is read as text, so the raw copy matches the file exactly.
    return pd.read_csv(DATA + name + ".csv", dtype=str, keep_default_na=False)


def dhaka(value):
    """Read a CSV time as Dhaka time (UTC+6). Empty text becomes None."""
    value = value.strip()
    if not value:
        return None
    return pd.Timestamp(value).tz_localize("Asia/Dhaka").to_pydatetime()


def clean(row):
    return {k: v for k, v in row.items() if k not in SECRET_COLUMNS}


def bulk_insert(conn, table, rows, size=500):
    """Send rows in chunks: one network round trip per chunk, not per row."""
    if not rows:
        return
    for start in range(0, len(rows), size):
        chunk = rows[start:start + size]
        conn.execute(insert(T[table]).values(chunk).on_conflict_do_nothing())
        if len(rows) > size:
            print(f"  {table}: {min(start + size, len(rows))}/{len(rows)}", flush=True)


def save_raw(conn, name, df):
    """Keep an untouched copy of every row (minus secrets) in raw_rows."""
    rows = [
        {"source_file": name + ".csv", "source_row": i + 2, "data": clean(r)}
        for i, r in enumerate(df.to_dict("records"))   # row 1 is the header
    ]
    bulk_insert(conn, "raw_rows", rows)


def reject(conn, name, bad):
    """Record refused rows, with the reason, in ingestion_attempts."""
    bulk_insert(conn, "ingestion_attempts", [
        {"claimed_device_id": r.get("device_id"), "payload": clean(r),
         "source_file": name + ".csv", "source_row": n,
         "outcome": "invalid", "reason": why}
        for n, r, why in bad
    ])


def load_users(conn):
    df = read("users")
    save_raw(conn, "users", df)
    good, bad = [], []
    for i, r in enumerate(df.to_dict("records")):
        if r["role"] in ("nurse", "supervisor", "admin", "auditor"):
            good.append(r)
        else:
            bad.append((i + 2, r, "unknown role"))
    bulk_insert(conn, "users", good)
    reject(conn, "users", bad)
    print(f"users: {len(good)} passed checks, {len(bad)} rejected")


def load_mothers(conn):
    df = read("mothers")
    save_raw(conn, "mothers", df)
    good, bad = [], []
    for i, r in enumerate(df.to_dict("records")):
        why = None
        try:
            age = int(r["age"])
            delivered = date.fromisoformat(r["delivery_date"])
            registered = date.fromisoformat(r["registration_date"])
        except ValueError:
            why = "unreadable number or date"
        else:
            if not 10 <= age <= 60:
                why = "age outside 10-60"
            elif r["delivery_type"] not in ("vaginal", "cesarean"):
                why = "unknown delivery_type"
            elif r["delivery_location"] not in ("facility", "home"):
                why = "unknown delivery_location"
            elif registered < delivered:
                why = "registered before delivery"
        if why:
            bad.append((i + 2, r, why))
        else:
            good.append({
                "mother_id": r["mother_id"], "age": age,
                "delivery_date": delivered, "delivery_type": r["delivery_type"],
                "delivery_location": r["delivery_location"],
                "registered_on": registered,
            })
    bulk_insert(conn, "mothers", good)
    reject(conn, "mothers", bad)
    print(f"mothers: {len(good)} passed checks, {len(bad)} rejected")


def load_devices(conn):
    df = read("devices")
    save_raw(conn, "devices", df)
    mothers = {m for (m,) in conn.execute(text("SELECT mother_id FROM mothers"))}
    # devices.csv says "revoked" but not when; the revocation events say when.
    revoked = {
        e["device_id"]: dhaka(e["event_timestamp"])
        for e in read("device_events").to_dict("records")
        if e["event_type"] == "device_revoked"
    }
    devices, assignments, bad = [], [], []
    for i, r in enumerate(df.to_dict("records")):
        why = None
        try:
            registered = date.fromisoformat(r["registration_date"])
            last_seen = dhaka(r["last_seen"])
            assigned_at = dhaka(r["registration_date"])
        except (ValueError, TypeError):
            why = "unreadable date"
        else:
            if not r["device_token"]:
                why = "missing token"
            elif r["mother_id"] not in mothers:
                why = "unknown mother"
            elif r["status"] == "revoked" and r["device_id"] not in revoked:
                why = "revoked but no revocation event"
        if why:
            bad.append((i + 2, r, why))
            continue
        devices.append({
            "device_id": r["device_id"],
            # Only a one-way hash of the token is stored, never the token.
            "token_hash": hashlib.sha256(r["device_token"].encode()).hexdigest(),
            "registered_on": registered,
            "last_seen_at": last_seen,
            "revoked_at": revoked[r["device_id"]] if r["status"] == "revoked" else None,
        })
        assignments.append({
            "device_id": r["device_id"], "mother_id": r["mother_id"],
            "assigned_at": assigned_at, "unassigned_at": None,
        })
    bulk_insert(conn, "devices", devices)
    bulk_insert(conn, "device_assignments", assignments)
    reject(conn, "devices", bad)
    print(f"devices: {len(devices)} passed checks, {len(bad)} rejected")


def load_followups(conn):
    df = read("followups")
    save_raw(conn, "followups", df)
    mothers = {m for (m,) in conn.execute(text("SELECT mother_id FROM mothers"))}
    good, bad = [], []
    for i, r in enumerate(df.to_dict("records")):
        why = None
        try:
            day = int(r["scheduled_day"])
            due = date.fromisoformat(r["scheduled_date"])
            done = dhaka(r["completed_at"])
        except (ValueError, TypeError):
            why = "unreadable number or date"
        else:
            if day not in (1, 3, 7, 14, 42):
                why = "scheduled_day not allowed"
            elif r["status"] not in ("pending", "completed", "missed"):
                why = "unknown status"
            elif r["mother_id"] not in mothers:
                why = "unknown mother"
            elif (r["status"] == "completed") != (done is not None):
                why = "status and completed_at disagree"
        if why:
            bad.append((i + 2, r, why))
        else:
            good.append({
                "followup_id": r["followup_id"], "mother_id": r["mother_id"],
                "scheduled_day": day, "due_date": due,
                "status": r["status"], "completed_at": done,
            })
    bulk_insert(conn, "followups", good)
    reject(conn, "followups", bad)
    print(f"followups: {len(good)} passed checks, {len(bad)} rejected")


def load_device_events(conn):
    df = read("device_events")
    save_raw(conn, "device_events", df)
    main_cols = ("event_id", "device_id", "event_type", "event_timestamp")
    good, bad = [], []
    for i, r in enumerate(df.to_dict("records")):
        why = None
        try:
            when = dhaka(r["event_timestamp"])
        except (ValueError, TypeError):
            why = "unreadable time"
        else:
            if when is None:
                why = "missing time"
            elif not (r["event_id"] and r["device_id"] and r["event_type"]):
                why = "missing id or type"
        if why:
            bad.append((i + 2, r, why))
        else:
            extra = {k: v for k, v in clean(r).items()
                     if v != "" and k not in main_cols}
            good.append({
                "event_id": r["event_id"], "device_id": r["device_id"],
                "event_type": r["event_type"], "occurred_at": when,
                "details": extra,
            })
    bulk_insert(conn, "device_events", good)
    reject(conn, "device_events", bad)
    print(f"device_events: {len(good)} passed checks, {len(bad)} rejected")


def load_access_logs(conn):
    df = read("access_requests")
    save_raw(conn, "access_requests", df)
    users = {u for (u,) in conn.execute(text("SELECT user_id FROM users"))}
    good, bad = [], []
    for i, r in enumerate(df.to_dict("records")):
        why = None
        try:
            when = dhaka(r["timestamp"])
        except (ValueError, TypeError):
            why = "unreadable time"
        else:
            if when is None:
                why = "missing time"
            elif not r["action"]:
                why = "missing action"
            elif r["authenticated"] not in ("True", "False"):
                why = "authenticated is not True/False"
            elif r["access_result"] not in ("allowed", "denied"):
                why = "unknown access_result"
            elif r["role"] not in ("nurse", "supervisor", "admin", "auditor"):
                why = "unknown role"
            elif r["user_id"] not in users:
                why = "unknown user"
            elif r["authenticated"] == "False" and r["access_result"] == "allowed":
                why = "allowed without authentication"
        if why:
            bad.append((i + 2, r, why))
        else:
            good.append({
                "request_id": r["request_id"], "user_id": r["user_id"],
                "role": r["role"], "action": r["action"],
                "authenticated": r["authenticated"] == "True",
                "allowed": r["access_result"] == "allowed",
                "occurred_at": when,
            })
    bulk_insert(conn, "access_logs", good)
    reject(conn, "access_requests", bad)
    print(f"access_logs: {len(good)} passed checks, {len(bad)} rejected")


def main():
    with engine.begin() as conn:       # one transaction: all or nothing
        load_users(conn)
        load_mothers(conn)
        load_devices(conn)
        load_followups(conn)
        load_device_events(conn)
        load_access_logs(conn)
        for table in ("users", "mothers", "devices", "device_assignments",
                      "followups", "device_events", "access_logs",
                      "raw_rows", "ingestion_attempts"):
            n = conn.execute(text(f"SELECT count(*) FROM {table}")).scalar()
            print(f"in database: {table} = {n}")


if __name__ == "__main__":
    main()
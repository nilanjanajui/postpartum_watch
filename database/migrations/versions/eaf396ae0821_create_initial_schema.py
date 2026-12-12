"""create initial schema

Revision ID: eaf396ae0821
Revises: 
Create Date: 2026-12-12 21:32:55.704757

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'eaf396ae0821'
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

def upgrade() -> None:
    op.execute("""
    CREATE TABLE mothers (
      mother_id         text PRIMARY KEY,
      age               smallint NOT NULL CHECK (age BETWEEN 10 AND 60),
      delivery_date     date NOT NULL,
      delivery_type     text NOT NULL CHECK (delivery_type IN ('vaginal','cesarean')),
      delivery_location text NOT NULL CHECK (delivery_location IN ('facility','home')),
      registered_on     date NOT NULL CHECK (registered_on >= delivery_date)
    );
    CREATE TABLE devices (
      device_id     text PRIMARY KEY,
      token_hash    text NOT NULL UNIQUE,
      registered_on date NOT NULL,
      last_seen_at  timestamptz,
      revoked_at    timestamptz
    );
    CREATE TABLE device_assignments (
      assignment_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      device_id     text NOT NULL REFERENCES devices,
      mother_id     text NOT NULL REFERENCES mothers,
      assigned_at   timestamptz NOT NULL,
      unassigned_at timestamptz CHECK (unassigned_at > assigned_at)
    );
    CREATE UNIQUE INDEX one_open_per_device ON device_assignments (device_id) WHERE unassigned_at IS NULL;
    CREATE UNIQUE INDEX one_open_per_mother ON device_assignments (mother_id) WHERE unassigned_at IS NULL;
    CREATE TABLE readings (
      reading_id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      device_id      text NOT NULL REFERENCES devices,
      record_id      uuid NOT NULL,
      mother_id      text NOT NULL REFERENCES mothers,
      measured_at    timestamptz NOT NULL,
      received_at    timestamptz NOT NULL DEFAULT now(),
      temp_c         numeric(4,2) CHECK (temp_c BETWEEN 25 AND 45),
      pulse_bpm      smallint CHECK (pulse_bpm BETWEEN 20 AND 250),
      spo2_pct       numeric(4,1) CHECK (spo2_pct BETWEEN 50 AND 100),
      motion_level   numeric(5,3) CHECK (motion_level >= 0),
      signal_quality text CHECK (signal_quality IN ('good','moderate','poor')),
      queued_offline boolean NOT NULL,
      CHECK (num_nonnulls(temp_c, pulse_bpm, spo2_pct) > 0),
      UNIQUE (device_id, record_id)
    );
    CREATE INDEX readings_mother_time ON readings (mother_id, measured_at DESC);
    CREATE INDEX readings_device_time ON readings (device_id, measured_at DESC);
    CREATE TABLE ingestion_attempts (
      attempt_id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      received_at       timestamptz NOT NULL DEFAULT now(),
      claimed_device_id text,
      payload           jsonb NOT NULL,
      source_file       text,
      source_row        integer,
      outcome           text NOT NULL CHECK (outcome IN
        ('accepted','duplicate','conflict','invalid','unauthorized','revoked','unregistered')),
      reason            text,
      UNIQUE (source_file, source_row)
    );
    CREATE TABLE followups (
      followup_id   text PRIMARY KEY,
      mother_id     text NOT NULL REFERENCES mothers,
      scheduled_day smallint NOT NULL CHECK (scheduled_day IN (1,3,7,14,42)),
      due_date      date NOT NULL,
      status        text NOT NULL CHECK (status IN ('pending','completed','missed')),
      completed_at  timestamptz,
      UNIQUE (mother_id, scheduled_day),
      CHECK ((status = 'completed') = (completed_at IS NOT NULL))
    );
    CREATE INDEX followups_status_due ON followups (status, due_date);
    CREATE TABLE device_events (
      event_id    text PRIMARY KEY,
      device_id   text NOT NULL,
      event_type  text NOT NULL,
      occurred_at timestamptz NOT NULL,
      details     jsonb NOT NULL DEFAULT '{}'
    );
    CREATE INDEX device_events_device_time ON device_events (device_id, occurred_at);
    CREATE TABLE users (
      user_id  text PRIMARY KEY,
      username text NOT NULL UNIQUE,
      role     text NOT NULL CHECK (role IN ('nurse','supervisor','admin','auditor'))
    );
    CREATE TABLE access_logs (
      log_id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      request_id    text UNIQUE,
      user_id       text REFERENCES users,
      action        text NOT NULL,
      authenticated boolean NOT NULL,
      allowed       boolean NOT NULL CHECK (authenticated OR NOT allowed),
      occurred_at   timestamptz NOT NULL
    );
    CREATE INDEX access_logs_time ON access_logs (occurred_at);
    """)


def downgrade() -> None:
    # Destroys all data in these tables
    op.execute("""
    DROP TABLE access_logs, users, device_events, followups, ingestion_attempts,
               readings, device_assignments, devices, mothers;
    """)
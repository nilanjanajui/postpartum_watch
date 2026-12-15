"""add password hash, raw rows, access role

Revision ID: 5d62f888a3f2
Revises: eaf396ae0821
Create Date: 2026-12-15 02:32:03.935975

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '5d62f888a3f2'
down_revision: Union[str, Sequence[str], None] = 'eaf396ae0821'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("""
    ALTER TABLE users ADD COLUMN password_hash text;

    ALTER TABLE access_logs ADD COLUMN role text
      CHECK (role IN ('nurse','supervisor','admin','auditor'));

    CREATE TABLE raw_rows (
      raw_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
      source_file text NOT NULL,
      source_row  integer NOT NULL,
      data        jsonb NOT NULL,
      loaded_at   timestamptz NOT NULL DEFAULT now(),
      UNIQUE (source_file, source_row)
    );
    """)


def downgrade() -> None:
    # Deletes the new columns and table, including their data
    op.execute("""
    DROP TABLE raw_rows;
    ALTER TABLE access_logs DROP COLUMN role;
    ALTER TABLE users DROP COLUMN password_hash;
    """)
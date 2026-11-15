"""persist bounded source cursors and discovered calendar coverage

Revision ID: 0003_discovery_coverage
Revises: 0002_digest_delivery_change_ids
Create Date: 2026-11-09
"""

import sqlalchemy as sa
from alembic import op

revision = "0003_discovery_coverage"
down_revision = "0002_digest_delivery_change_ids"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "source_runs",
        sa.Column("coverage", sa.JSON(), server_default=sa.text("'{}'"), nullable=False),
    )
    op.create_table(
        "source_discovery_state",
        sa.Column("source_name", sa.String(), primary_key=True),
        sa.Column("cursor", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_table(
        "discovered_calendars",
        sa.Column("url", sa.String(), primary_key=True),
        sa.Column("source_name", sa.String(), nullable=False, unique=True),
        sa.Column("discovered_from", sa.String(), nullable=False),
        sa.Column("parent_source", sa.String(), nullable=False),
        sa.Column("discovered_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_attempt_at", sa.DateTime(timezone=True)),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.true()),
    )
    op.create_index("ix_discovered_calendars_source_name", "discovered_calendars", ["source_name"])
    op.create_index("ix_discovered_calendars_parent_source", "discovered_calendars", ["parent_source"])
    op.create_index("ix_discovered_calendars_discovered_at", "discovered_calendars", ["discovered_at"])
    op.create_index("ix_discovered_calendars_last_seen_at", "discovered_calendars", ["last_seen_at"])
    op.create_index("ix_discovered_calendars_last_attempt_at", "discovered_calendars", ["last_attempt_at"])


def downgrade() -> None:
    op.drop_index("ix_discovered_calendars_last_attempt_at", table_name="discovered_calendars")
    op.drop_index("ix_discovered_calendars_last_seen_at", table_name="discovered_calendars")
    op.drop_index("ix_discovered_calendars_discovered_at", table_name="discovered_calendars")
    op.drop_index("ix_discovered_calendars_parent_source", table_name="discovered_calendars")
    op.drop_index("ix_discovered_calendars_source_name", table_name="discovered_calendars")
    op.drop_table("discovered_calendars")
    op.drop_table("source_discovery_state")
    op.drop_column("source_runs", "coverage")

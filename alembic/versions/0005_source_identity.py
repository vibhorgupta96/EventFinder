"""Preserve independent observations of a shared URL.

Revision ID: 0005_source_identity
Revises: 0004_delivery_outcome
"""
from alembic import op

revision = "0005_source_identity"
down_revision = "0004_delivery_outcome"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("event_sources") as batch:
        batch.drop_constraint("uq_event_source_url", type_="unique")
        batch.create_unique_constraint("uq_event_source_identity", ["event_id", "source_url", "source_name"])


def downgrade() -> None:
    raise RuntimeError("Source identity cannot be downgraded without losing observations")

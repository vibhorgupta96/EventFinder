"""Record uncertain Telegram attempts without retrying them blindly.

Revision ID: 0004_delivery_outcome
Revises: 0003_discovery_coverage
"""

import sqlalchemy as sa
from alembic import op

revision = "0004_delivery_outcome"
down_revision = "0003_discovery_coverage"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("digest_deliveries", sa.Column("outcome", sa.String(), nullable=False, server_default="pending"))
    op.add_column("digest_deliveries", sa.Column("attempt_started_at", sa.DateTime(timezone=True)))
    op.execute("UPDATE digest_deliveries SET outcome = 'confirmed' WHERE sent_at IS NOT NULL")
    # Legacy attempts did not distinguish a lost acknowledgement from an
    # explicit rejection. Require reconciliation rather than replaying them.
    op.execute("UPDATE digest_deliveries SET outcome = 'unknown' WHERE sent_at IS NULL AND attempt_count > 0")


def downgrade() -> None:
    op.drop_column("digest_deliveries", "attempt_started_at")
    op.drop_column("digest_deliveries", "outcome")

"""Keep organizer calendar retirement history without dropping source evidence."""

import sqlalchemy as sa
from alembic import op

revision = "0007_calendar_retirement"
down_revision = "0006_source_health_indices"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("discovered_calendars", sa.Column("retired_at", sa.DateTime()))
    op.add_column("discovered_calendars", sa.Column("retirement_reason", sa.String()))


def downgrade():
    with op.batch_alter_table("discovered_calendars") as batch:
        batch.drop_column("retirement_reason")
        batch.drop_column("retired_at")

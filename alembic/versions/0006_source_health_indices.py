"""Index latest attempt and successful completion lookups."""

from alembic import op

revision = "0006_source_health_indices"
down_revision = "0005_source_identity"
branch_labels = None
depends_on = None


def upgrade():
    op.create_index("ix_source_runs_attempt", "source_runs", ["source_name", "started_at", "id"])
    op.create_index("ix_source_runs_completion", "source_runs", ["source_name", "finished_at", "id"])


def downgrade():
    op.drop_index("ix_source_runs_completion", table_name="source_runs")
    op.drop_index("ix_source_runs_attempt", table_name="source_runs")

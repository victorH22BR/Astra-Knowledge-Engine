import sqlalchemy as sa
from alembic import op

revision = "0005_phase2b_catch_up"
down_revision = "0004_phase2b_persistence_guards"
branch_labels = None
depends_on = None


PROTECTED_STATES = (
    "'queued', 'preparing', 'snapshotting', 'snapshot_indexing', "
    "'catching_up', 'verifying', 'switching', 'failed'"
)


def upgrade() -> None:
    op.add_column(
        "embedding_migrations",
        sa.Column("catch_up_high_water_sequence", sa.Integer(), nullable=True),
    )
    op.execute(
        f"""
        CREATE TRIGGER trg_document_change_events_preserve_unapplied
        BEFORE DELETE ON document_change_events
        WHEN EXISTS (
            SELECT 1
            FROM embedding_migrations
            WHERE state IN ({PROTECTED_STATES})
              AND OLD.sequence > applied_sequence
        )
        BEGIN
            SELECT RAISE(ABORT, 'unapplied document change events cannot be deleted');
        END
        """
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_document_change_events_preserve_unapplied")
    op.drop_column("embedding_migrations", "catch_up_high_water_sequence")

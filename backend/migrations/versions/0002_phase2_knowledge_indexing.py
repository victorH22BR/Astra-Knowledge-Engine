import sqlalchemy as sa
from alembic import op

revision = "0002_phase2"
down_revision = "0001_phase1"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "embedding_configurations",
        sa.Column("configuration_id", sa.String(length=64), primary_key=True),
        sa.Column("collection_name", sa.String(length=128), nullable=False),
        sa.Column("configuration_json", sa.Text(), nullable=False),
        sa.Column("model_name", sa.String(length=128), nullable=False),
        sa.Column("model_digest", sa.String(length=128), nullable=False),
        sa.Column("vector_dimension", sa.Integer()),
        sa.Column("prefix_strategy", sa.String(length=64), nullable=False),
        sa.Column("lifecycle_state", sa.String(length=16), nullable=False),
        sa.Column("last_error_code", sa.String(length=40)),
        sa.Column("created_at", sa.String(length=32), nullable=False),
        sa.Column("updated_at", sa.String(length=32), nullable=False),
        sa.CheckConstraint(
            "lifecycle_state IN ('active', 'retained', 'building', 'failed', 'retired')",
            name="ck_embedding_configurations_lifecycle",
        ),
        sa.CheckConstraint("vector_dimension IS NULL OR vector_dimension > 0"),
        sa.UniqueConstraint("collection_name", name="uq_embedding_configurations_collection"),
    )
    op.create_index(
        "ix_embedding_configurations_lifecycle",
        "embedding_configurations",
        ["lifecycle_state"],
    )
    op.create_table(
        "indexing_control",
        sa.Column("id", sa.String(length=16), primary_key=True),
        sa.Column(
            "active_configuration_id",
            sa.String(length=64),
            sa.ForeignKey("embedding_configurations.configuration_id", ondelete="RESTRICT"),
        ),
        sa.Column("updated_at", sa.String(length=32), nullable=False),
    )
    op.create_table(
        "indexing_runs",
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column("kind", sa.String(length=16), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column(
            "configuration_id",
            sa.String(length=64),
            sa.ForeignKey("embedding_configurations.configuration_id", ondelete="SET NULL"),
        ),
        sa.Column("selected_documents", sa.Integer(), nullable=False),
        sa.Column("generated_chunks", sa.Integer(), nullable=False),
        sa.Column("reused_chunks", sa.Integer(), nullable=False),
        sa.Column("skipped_chunks", sa.Integer(), nullable=False),
        sa.Column("indexed_chunks", sa.Integer(), nullable=False),
        sa.Column("failed_chunks", sa.Integer(), nullable=False),
        sa.Column("reset_attempts_requested", sa.Boolean(), nullable=False),
        sa.Column("error_code", sa.String(length=40)),
        sa.Column("error_message", sa.String(length=300)),
        sa.Column("created_at", sa.String(length=32), nullable=False),
        sa.Column("started_at", sa.String(length=32)),
        sa.Column("finished_at", sa.String(length=32)),
        sa.CheckConstraint(
            "status IN ('pending', 'processing', 'succeeded', 'failed', 'interrupted')",
            name="ck_indexing_runs_status",
        ),
        sa.CheckConstraint(
            "kind IN ('document', 'batch', 'retry', 'reconcile')",
            name="ck_indexing_runs_kind",
        ),
    )
    op.create_index("ix_indexing_runs_status_created", "indexing_runs", ["status", "created_at"])
    op.create_table(
        "indexing_run_items",
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column(
            "run_id",
            sa.String(length=36),
            sa.ForeignKey("indexing_runs.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "document_id",
            sa.String(length=36),
            sa.ForeignKey("documents.id", ondelete="SET NULL"),
        ),
        sa.Column("document_id_snapshot", sa.String(length=36), nullable=False),
        sa.Column(
            "configuration_id",
            sa.String(length=64),
            sa.ForeignKey("embedding_configurations.configuration_id", ondelete="SET NULL"),
        ),
        sa.Column("configuration_key", sa.String(length=80), nullable=False),
        sa.Column("document_version", sa.Integer(), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("error_code", sa.String(length=40)),
        sa.Column("error_message", sa.String(length=300)),
        sa.Column("created_at", sa.String(length=32), nullable=False),
        sa.Column("started_at", sa.String(length=32)),
        sa.Column("finished_at", sa.String(length=32)),
        sa.CheckConstraint(
            "status IN ('pending', 'processing', 'indexed', 'failed', 'outdated', "
            "'skipped', 'interrupted')",
            name="ck_indexing_run_items_status",
        ),
    )
    op.create_index("ix_indexing_run_items_run_id", "indexing_run_items", ["run_id"])
    op.create_index(
        "uq_indexing_run_items_active_document_configuration",
        "indexing_run_items",
        ["document_id_snapshot", "configuration_key"],
        unique=True,
        sqlite_where=sa.text("status IN ('pending', 'processing')"),
    )
    op.create_table(
        "document_index_states",
        sa.Column(
            "document_id",
            sa.String(length=36),
            sa.ForeignKey("documents.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column(
            "configuration_id",
            sa.String(length=64),
            sa.ForeignKey("embedding_configurations.configuration_id", ondelete="RESTRICT"),
            primary_key=True,
        ),
        sa.Column("model_name", sa.String(length=128), nullable=False),
        sa.Column("model_digest", sa.String(length=128), nullable=False),
        sa.Column("vector_dimension", sa.Integer(), nullable=False),
        sa.Column("document_version", sa.Integer(), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column(
            "last_run_id",
            sa.String(length=36),
            sa.ForeignKey("indexing_runs.id", ondelete="SET NULL"),
        ),
        sa.Column("last_indexed_at", sa.String(length=32)),
        sa.Column("error_code", sa.String(length=40)),
        sa.Column("error_message", sa.String(length=300)),
        sa.Column("updated_at", sa.String(length=32), nullable=False),
        sa.CheckConstraint(
            "status IN ('pending', 'processing', 'indexed', 'failed', 'outdated')",
            name="ck_document_index_states_status",
        ),
        sa.CheckConstraint("attempt_count >= 0", name="ck_document_index_states_attempt_count"),
    )
    op.create_index(
        "ix_document_index_states_configuration_status",
        "document_index_states",
        ["configuration_id", "status"],
    )
    op.create_table(
        "vector_cleanup_outbox",
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column("document_id_snapshot", sa.String(length=36), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("last_error_code", sa.String(length=40)),
        sa.Column("last_error_message", sa.String(length=300)),
        sa.Column("created_at", sa.String(length=32), nullable=False),
        sa.Column("next_attempt_at", sa.String(length=32), nullable=False),
        sa.Column("last_attempt_at", sa.String(length=32)),
        sa.Column("processed_at", sa.String(length=32)),
        sa.CheckConstraint("attempt_count >= 0", name="ck_vector_cleanup_attempt_count"),
    )
    op.create_index(
        "uq_vector_cleanup_outbox_pending_document",
        "vector_cleanup_outbox",
        ["document_id_snapshot"],
        unique=True,
        sqlite_where=sa.text("processed_at IS NULL"),
    )
    op.create_index(
        "ix_vector_cleanup_outbox_due",
        "vector_cleanup_outbox",
        ["processed_at", "next_attempt_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_vector_cleanup_outbox_due", table_name="vector_cleanup_outbox")
    op.drop_index("uq_vector_cleanup_outbox_pending_document", table_name="vector_cleanup_outbox")
    op.drop_table("vector_cleanup_outbox")
    op.drop_index(
        "ix_document_index_states_configuration_status",
        table_name="document_index_states",
    )
    op.drop_table("document_index_states")
    op.drop_index(
        "uq_indexing_run_items_active_document_configuration",
        table_name="indexing_run_items",
    )
    op.drop_index("ix_indexing_run_items_run_id", table_name="indexing_run_items")
    op.drop_table("indexing_run_items")
    op.drop_index("ix_indexing_runs_status_created", table_name="indexing_runs")
    op.drop_table("indexing_runs")
    op.drop_table("indexing_control")
    op.drop_index("ix_embedding_configurations_lifecycle", table_name="embedding_configurations")
    op.drop_table("embedding_configurations")

import sqlalchemy as sa
from alembic import op

revision = "0003_phase2b_persistence"
down_revision = "0002_phase2"
branch_labels = None
depends_on = None

ACTIVE_STATES = (
    "'queued', 'preparing', 'snapshotting', 'snapshot_indexing', "
    "'catching_up', 'verifying', 'switching'"
)


def upgrade() -> None:
    op.create_table(
        "embedding_migrations",
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column(
            "source_configuration_id",
            sa.String(length=64),
            sa.ForeignKey("embedding_configurations.configuration_id", ondelete="RESTRICT"),
            nullable=False,
        ),
        sa.Column(
            "target_configuration_id",
            sa.String(length=64),
            sa.ForeignKey("embedding_configurations.configuration_id", ondelete="RESTRICT"),
        ),
        sa.Column("requested_target_model_name", sa.String(length=128), nullable=False),
        sa.Column("frozen_target_configuration_json", sa.Text()),
        sa.Column("state", sa.String(length=24), nullable=False),
        sa.Column("snapshot_generation", sa.Integer(), nullable=False),
        sa.Column("snapshot_high_water_sequence", sa.Integer()),
        sa.Column("snapshot_complete", sa.Boolean(), nullable=False),
        sa.Column("snapshot_items_total", sa.Integer(), nullable=False),
        sa.Column("snapshot_items_done", sa.Integer(), nullable=False),
        sa.Column("applied_sequence", sa.Integer(), nullable=False),
        sa.Column("verification_sequence", sa.Integer()),
        sa.Column("lease_owner", sa.String(length=128)),
        sa.Column("lease_expires_at", sa.String(length=32)),
        sa.Column("last_heartbeat_at", sa.String(length=32)),
        sa.Column("fencing_token", sa.Integer(), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("reset_attempts_count", sa.Integer(), nullable=False),
        sa.Column("reset_attempts_requested", sa.Boolean(), nullable=False),
        sa.Column("last_reset_at", sa.String(length=32)),
        sa.Column("last_error_code", sa.String(length=64)),
        sa.Column("last_error_message", sa.String(length=300)),
        sa.Column("created_at", sa.String(length=32), nullable=False),
        sa.Column("started_at", sa.String(length=32)),
        sa.Column("updated_at", sa.String(length=32), nullable=False),
        sa.Column("finished_at", sa.String(length=32)),
        sa.Column("switched_at", sa.String(length=32)),
        sa.CheckConstraint(
            "state IN ('queued', 'preparing', 'snapshotting', 'snapshot_indexing', "
            "'catching_up', 'verifying', 'switching', 'completed', 'failed', 'cancelled')",
            name="ck_embedding_migrations_state",
        ),
        sa.CheckConstraint(
            "(target_configuration_id IS NULL AND frozen_target_configuration_json IS NULL) OR "
            "(target_configuration_id IS NOT NULL AND "
            "frozen_target_configuration_json IS NOT NULL)",
            name="ck_embedding_migrations_target_identity_pair",
        ),
        sa.CheckConstraint(
            "target_configuration_id IS NULL OR target_configuration_id != source_configuration_id",
            name="ck_embedding_migrations_distinct_configurations",
        ),
        sa.CheckConstraint("snapshot_generation >= 0", name="ck_embedding_migrations_generation"),
        sa.CheckConstraint(
            "snapshot_high_water_sequence IS NULL OR snapshot_high_water_sequence >= 0",
            name="ck_embedding_migrations_snapshot_high_water",
        ),
        sa.CheckConstraint(
            "applied_sequence >= 0",
            name="ck_embedding_migrations_applied_sequence",
        ),
        sa.CheckConstraint(
            "snapshot_items_total >= 0 AND snapshot_items_done >= 0 AND "
            "snapshot_items_done <= snapshot_items_total",
            name="ck_embedding_migrations_snapshot_progress",
        ),
        sa.CheckConstraint("attempt_count >= 0", name="ck_embedding_migrations_attempt_count"),
        sa.CheckConstraint("reset_attempts_count >= 0", name="ck_embedding_migrations_reset_count"),
        sa.CheckConstraint("fencing_token >= 0", name="ck_embedding_migrations_fencing_token"),
        sa.CheckConstraint(
            "(lease_owner IS NULL AND lease_expires_at IS NULL) OR "
            "(lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL AND fencing_token > 0)",
            name="ck_embedding_migrations_lease_consistency",
        ),
    )
    op.create_index(
        "uq_embedding_migrations_one_active",
        "embedding_migrations",
        [sa.text("(1)")],
        unique=True,
        sqlite_where=sa.text(f"state IN ({ACTIVE_STATES})"),
    )
    op.create_index(
        "ix_embedding_migrations_state_updated",
        "embedding_migrations",
        ["state", "updated_at"],
    )
    op.create_index(
        "ix_embedding_migrations_source_created",
        "embedding_migrations",
        ["source_configuration_id", "created_at"],
    )
    op.create_index(
        "ix_embedding_migrations_target_configuration",
        "embedding_migrations",
        ["target_configuration_id"],
    )

    op.create_table(
        "embedding_migration_items",
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column(
            "migration_id",
            sa.String(length=36),
            sa.ForeignKey("embedding_migrations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("document_id_snapshot", sa.String(length=36), nullable=False),
        sa.Column("document_version", sa.Integer()),
        sa.Column("content_hash", sa.String(length=64)),
        sa.Column("snapshot_generation", sa.Integer()),
        sa.Column("event_sequence", sa.Integer()),
        sa.Column("phase", sa.String(length=16), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column(
            "indexing_run_id",
            sa.String(length=36),
            sa.ForeignKey("indexing_runs.id", ondelete="SET NULL"),
        ),
        sa.Column(
            "indexing_run_item_id",
            sa.String(length=36),
            sa.ForeignKey("indexing_run_items.id", ondelete="SET NULL"),
        ),
        sa.Column("last_error_code", sa.String(length=64)),
        sa.Column("last_error_message", sa.String(length=300)),
        sa.Column("created_at", sa.String(length=32), nullable=False),
        sa.Column("updated_at", sa.String(length=32), nullable=False),
        sa.Column("started_at", sa.String(length=32)),
        sa.Column("finished_at", sa.String(length=32)),
        sa.CheckConstraint(
            "phase IN ('snapshot', 'catch_up')",
            name="ck_embedding_migration_items_phase",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'processing', 'succeeded', 'superseded', 'failed', "
            "'interrupted')",
            name="ck_embedding_migration_items_status",
        ),
        sa.CheckConstraint("attempt_count >= 0", name="ck_embedding_migration_items_attempt_count"),
        sa.CheckConstraint(
            "(phase = 'snapshot' AND snapshot_generation IS NOT NULL AND "
            "event_sequence IS NULL AND document_version IS NOT NULL AND content_hash IS NOT NULL) "
            "OR (phase = 'catch_up' AND snapshot_generation IS NULL AND "
            "event_sequence IS NOT NULL)",
            name="ck_embedding_migration_items_phase_identity",
        ),
        sa.CheckConstraint("document_version IS NULL OR document_version > 0"),
        sa.CheckConstraint("snapshot_generation IS NULL OR snapshot_generation >= 0"),
        sa.CheckConstraint("event_sequence IS NULL OR event_sequence > 0"),
    )
    op.create_index(
        "uq_embedding_migration_items_snapshot_document",
        "embedding_migration_items",
        ["migration_id", "snapshot_generation", "document_id_snapshot"],
        unique=True,
        sqlite_where=sa.text("phase = 'snapshot'"),
    )
    op.create_index(
        "uq_embedding_migration_items_event_sequence",
        "embedding_migration_items",
        ["migration_id", "event_sequence"],
        unique=True,
        sqlite_where=sa.text("phase = 'catch_up'"),
    )
    op.create_index(
        "ix_embedding_migration_items_pending",
        "embedding_migration_items",
        ["migration_id", "phase", "status", "id"],
    )
    op.create_index(
        "ix_embedding_migration_items_document",
        "embedding_migration_items",
        ["document_id_snapshot", "migration_id"],
    )

    op.create_table(
        "document_change_events",
        sa.Column("sequence", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("document_id_snapshot", sa.String(length=36), nullable=False),
        sa.Column("event_kind", sa.String(length=24), nullable=False),
        sa.Column("document_version", sa.Integer()),
        sa.Column("content_hash", sa.String(length=64)),
        sa.Column("created_at", sa.String(length=32), nullable=False),
        sa.CheckConstraint(
            "event_kind IN ('upsert', 'delete', 'metadata_refresh')",
            name="ck_document_change_events_kind",
        ),
        sa.CheckConstraint(
            "document_version IS NULL OR document_version > 0",
            name="ck_document_change_events_document_version",
        ),
        sqlite_autoincrement=True,
    )
    op.create_index(
        "ix_document_change_events_document_sequence",
        "document_change_events",
        ["document_id_snapshot", "sequence"],
    )

    op.create_table(
        "document_vector_work_claims",
        sa.Column("document_id_snapshot", sa.String(length=36), primary_key=True),
        sa.Column("owner_kind", sa.String(length=16)),
        sa.Column("owner_id", sa.String(length=36)),
        sa.Column("fencing_token", sa.Integer(), nullable=False),
        sa.Column("lease_expires_at", sa.String(length=32)),
        sa.Column("operation_kind", sa.String(length=16)),
        sa.Column("operation_state", sa.String(length=16), nullable=False),
        sa.Column("operation_started_at", sa.String(length=32)),
        sa.Column("created_at", sa.String(length=32), nullable=False),
        sa.Column("updated_at", sa.String(length=32), nullable=False),
        sa.CheckConstraint(
            "owner_kind IS NULL OR owner_kind IN ('migration', 'outbox')",
            name="ck_document_vector_work_claims_owner_kind",
        ),
        sa.CheckConstraint(
            "operation_kind IS NULL OR operation_kind IN ('upsert', 'delete')",
            name="ck_document_vector_work_claims_operation_kind",
        ),
        sa.CheckConstraint(
            "operation_state IN ('idle', 'in_flight', 'uncertain')",
            name="ck_document_vector_work_claims_operation_state",
        ),
        sa.CheckConstraint(
            "fencing_token >= 0",
            name="ck_document_vector_work_claims_fencing_token",
        ),
        sa.CheckConstraint(
            "(owner_kind IS NULL AND owner_id IS NULL AND lease_expires_at IS NULL AND "
            "operation_kind IS NULL AND operation_state = 'idle') OR "
            "(owner_kind IS NOT NULL AND owner_id IS NOT NULL AND "
            "fencing_token > 0 AND "
            "((operation_state = 'idle' AND lease_expires_at IS NOT NULL AND "
            "operation_kind IS NULL) OR "
            "(operation_state = 'in_flight' AND lease_expires_at IS NOT NULL AND "
            "operation_kind IS NOT NULL) OR "
            "(operation_state = 'uncertain' AND operation_kind IS NOT NULL)))",
            name="ck_document_vector_work_claims_ownership_consistency",
        ),
    )
    op.create_index(
        "ix_document_vector_work_claims_owner",
        "document_vector_work_claims",
        ["owner_kind", "owner_id"],
    )
    op.create_index(
        "ix_document_vector_work_claims_expiry",
        "document_vector_work_claims",
        ["operation_state", "lease_expires_at"],
    )

    _create_triggers()


def _create_triggers() -> None:
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_start_queued
        BEFORE INSERT ON embedding_migrations
        WHEN NEW.state != 'queued'
        BEGIN
            SELECT RAISE(ABORT, 'embedding migrations must start queued');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_valid_transition
        BEFORE UPDATE OF state ON embedding_migrations
        WHEN OLD.state != NEW.state AND NOT (
            (OLD.state = 'queued' AND NEW.state IN ('preparing', 'failed', 'cancelled')) OR
            (OLD.state = 'preparing' AND NEW.state IN ('snapshotting', 'failed', 'cancelled')) OR
            (OLD.state = 'snapshotting' AND NEW.state IN
                ('snapshot_indexing', 'failed', 'cancelled')) OR
            (OLD.state = 'snapshot_indexing' AND NEW.state IN
                ('catching_up', 'failed', 'cancelled')) OR
            (OLD.state = 'catching_up' AND NEW.state IN ('verifying', 'failed', 'cancelled')) OR
            (OLD.state = 'verifying' AND NEW.state IN
                ('catching_up', 'switching', 'failed', 'cancelled')) OR
            (OLD.state = 'switching' AND NEW.state IN
                ('catching_up', 'verifying', 'completed', 'failed')) OR
            (OLD.state = 'failed' AND NEW.state IN
                ('preparing', 'snapshotting', 'snapshot_indexing', 'catching_up', 'verifying'))
        )
        BEGIN
            SELECT RAISE(ABORT, 'invalid embedding migration state transition');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_source_immutable
        BEFORE UPDATE OF source_configuration_id, requested_target_model_name
        ON embedding_migrations
        WHEN OLD.source_configuration_id != NEW.source_configuration_id OR
             OLD.requested_target_model_name != NEW.requested_target_model_name
        BEGIN
            SELECT RAISE(ABORT, 'embedding migration source identity is immutable');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_target_identity_immutable
        BEFORE UPDATE OF target_configuration_id, frozen_target_configuration_json
        ON embedding_migrations
        WHEN OLD.target_configuration_id IS NOT NULL AND (
            OLD.target_configuration_id IS NOT NEW.target_configuration_id OR
            OLD.frozen_target_configuration_json IS NOT NEW.frozen_target_configuration_json
        )
        BEGIN
            SELECT RAISE(ABORT, 'resolved embedding migration target identity is immutable');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_configurations_frozen_migration_target
        BEFORE UPDATE OF configuration_id, collection_name, configuration_json, model_name,
            model_digest, vector_dimension, prefix_strategy
        ON embedding_configurations
        WHEN EXISTS (
            SELECT 1
            FROM embedding_migrations
            WHERE target_configuration_id = OLD.configuration_id
        ) AND (
            OLD.configuration_id IS NOT NEW.configuration_id OR
            OLD.collection_name IS NOT NEW.collection_name OR
            OLD.configuration_json IS NOT NEW.configuration_json OR
            OLD.model_name IS NOT NEW.model_name OR
            OLD.model_digest IS NOT NEW.model_digest OR
            OLD.vector_dimension IS NOT NEW.vector_dimension OR
            OLD.prefix_strategy IS NOT NEW.prefix_strategy
        )
        BEGIN
            SELECT RAISE(ABORT, 'embedding configuration is frozen as a migration target');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_document_change_events_immutable
        BEFORE UPDATE ON document_change_events
        BEGIN
            SELECT RAISE(ABORT, 'document change events are immutable');
        END
        """
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_document_change_events_immutable")
    op.execute("DROP TRIGGER IF EXISTS trg_embedding_configurations_frozen_migration_target")
    op.execute("DROP TRIGGER IF EXISTS trg_embedding_migrations_target_identity_immutable")
    op.execute("DROP TRIGGER IF EXISTS trg_embedding_migrations_source_immutable")
    op.execute("DROP TRIGGER IF EXISTS trg_embedding_migrations_valid_transition")
    op.execute("DROP TRIGGER IF EXISTS trg_embedding_migrations_start_queued")
    op.drop_index("ix_document_vector_work_claims_expiry", table_name="document_vector_work_claims")
    op.drop_index("ix_document_vector_work_claims_owner", table_name="document_vector_work_claims")
    op.drop_table("document_vector_work_claims")
    op.drop_index(
        "ix_document_change_events_document_sequence",
        table_name="document_change_events",
    )
    op.drop_table("document_change_events")
    op.drop_index(
        "ix_embedding_migration_items_document",
        table_name="embedding_migration_items",
    )
    op.drop_index(
        "ix_embedding_migration_items_pending",
        table_name="embedding_migration_items",
    )
    op.drop_index(
        "uq_embedding_migration_items_event_sequence",
        table_name="embedding_migration_items",
    )
    op.drop_index(
        "uq_embedding_migration_items_snapshot_document",
        table_name="embedding_migration_items",
    )
    op.drop_table("embedding_migration_items")
    op.drop_index(
        "ix_embedding_migrations_target_configuration",
        table_name="embedding_migrations",
    )
    op.drop_index("ix_embedding_migrations_source_created", table_name="embedding_migrations")
    op.drop_index("ix_embedding_migrations_state_updated", table_name="embedding_migrations")
    op.drop_index("uq_embedding_migrations_one_active", table_name="embedding_migrations")
    op.drop_table("embedding_migrations")

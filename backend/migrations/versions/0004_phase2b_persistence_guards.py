import sqlalchemy as sa
from alembic import op

revision = "0004_phase2b_persistence_guards"
down_revision = "0003_phase2b_persistence"
branch_labels = None
depends_on = None


ITEM_INDEXES = (
    (
        "uq_embedding_migration_items_snapshot_document",
        ["migration_id", "snapshot_generation", "document_id_snapshot"],
        True,
        "phase = 'snapshot'",
    ),
    (
        "uq_embedding_migration_items_event_sequence",
        ["migration_id", "event_sequence"],
        True,
        "phase = 'catch_up'",
    ),
    (
        "ix_embedding_migration_items_pending",
        ["migration_id", "phase", "status", "id"],
        False,
        None,
    ),
    (
        "ix_embedding_migration_items_document",
        ["document_id_snapshot", "migration_id"],
        False,
        None,
    ),
)


def _create_migration_items_table(name: str, *, ondelete: str) -> None:
    op.create_table(
        name,
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column(
            "migration_id",
            sa.String(length=36),
            sa.ForeignKey("embedding_migrations.id", ondelete=ondelete),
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


def _create_migration_item_indexes() -> None:
    for name, columns, unique, predicate in ITEM_INDEXES:
        op.create_index(
            name,
            "embedding_migration_items",
            columns,
            unique=unique,
            sqlite_where=sa.text(predicate) if predicate else None,
        )


def _rebuild_migration_items(*, ondelete: str) -> None:
    for name, _columns, _unique, _predicate in ITEM_INDEXES:
        op.drop_index(name, table_name="embedding_migration_items")
    _create_migration_items_table("_embedding_migration_items_new", ondelete=ondelete)
    op.execute(
        """
        INSERT INTO _embedding_migration_items_new (
            id, migration_id, document_id_snapshot, document_version, content_hash,
            snapshot_generation, event_sequence, phase, status, attempt_count,
            indexing_run_id, indexing_run_item_id, last_error_code, last_error_message,
            created_at, updated_at, started_at, finished_at
        )
        SELECT
            id, migration_id, document_id_snapshot, document_version, content_hash,
            snapshot_generation, event_sequence, phase, status, attempt_count,
            indexing_run_id, indexing_run_item_id, last_error_code, last_error_message,
            created_at, updated_at, started_at, finished_at
        FROM embedding_migration_items
        """
    )
    op.drop_table("embedding_migration_items")
    op.rename_table("_embedding_migration_items_new", "embedding_migration_items")
    _create_migration_item_indexes()


def upgrade() -> None:
    _rebuild_migration_items(ondelete="RESTRICT")
    op.execute(
        """
        UPDATE embedding_migrations
        SET snapshot_items_total = (
                SELECT COUNT(*)
                FROM embedding_migration_items
                WHERE migration_id = embedding_migrations.id
                  AND phase = 'snapshot'
                  AND snapshot_generation = embedding_migrations.snapshot_generation
            ),
            snapshot_items_done = (
                SELECT COUNT(*)
                FROM embedding_migration_items
                WHERE migration_id = embedding_migrations.id
                  AND phase = 'snapshot'
                  AND snapshot_generation = embedding_migrations.snapshot_generation
                  AND status IN ('succeeded', 'superseded')
            )
        """
    )
    _create_triggers()


def _create_triggers() -> None:
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_no_delete
        BEFORE DELETE ON embedding_migrations
        BEGIN
            SELECT RAISE(ABORT, 'embedding migration history cannot be deleted');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_no_replace
        BEFORE INSERT ON embedding_migrations
        WHEN EXISTS (
            SELECT 1 FROM embedding_migrations WHERE id = NEW.id
        )
        BEGIN
            SELECT RAISE(ABORT, 'existing migration history cannot be replaced');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_document_vector_claims_no_delete
        BEFORE DELETE ON document_vector_work_claims
        BEGIN
            SELECT RAISE(ABORT, 'vector-work fencing history cannot be deleted');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_document_vector_claims_no_replace
        BEFORE INSERT ON document_vector_work_claims
        WHEN EXISTS (
            SELECT 1 FROM document_vector_work_claims
            WHERE document_id_snapshot = NEW.document_id_snapshot
        )
        BEGIN
            SELECT RAISE(ABORT, 'existing vector-work claims must be updated, not replaced');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_fencing_monotonic
        BEFORE UPDATE OF fencing_token ON embedding_migrations
        WHEN NEW.fencing_token < OLD.fencing_token
        BEGIN
            SELECT RAISE(ABORT, 'embedding migration fencing token cannot decrease');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_fencing_acquisition
        BEFORE UPDATE OF lease_owner, lease_expires_at, fencing_token ON embedding_migrations
        WHEN NEW.lease_owner IS NOT NULL AND (
            (OLD.lease_owner IS NULL AND NEW.fencing_token <= OLD.fencing_token) OR
            (OLD.lease_owner IS NOT NULL AND NEW.lease_owner IS NOT OLD.lease_owner
                AND NEW.fencing_token <= OLD.fencing_token) OR
            (OLD.lease_owner IS NOT NULL
                AND julianday(OLD.lease_expires_at) <= julianday('now')
                AND NEW.lease_expires_at IS NOT OLD.lease_expires_at
                AND NEW.fencing_token <= OLD.fencing_token)
        )
        BEGIN
            SELECT RAISE(ABORT, 'embedding migration acquisition requires a higher fencing token');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_document_vector_claims_fencing_monotonic
        BEFORE UPDATE OF fencing_token ON document_vector_work_claims
        WHEN NEW.fencing_token < OLD.fencing_token
        BEGIN
            SELECT RAISE(ABORT, 'vector-work fencing token cannot decrease');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_document_vector_claims_fencing_acquisition
        BEFORE UPDATE OF owner_kind, owner_id, lease_expires_at, fencing_token
        ON document_vector_work_claims
        WHEN NEW.owner_kind IS NOT NULL AND (
            (OLD.owner_kind IS NULL AND NEW.fencing_token <= OLD.fencing_token) OR
            (OLD.owner_kind IS NOT NULL AND (
                NEW.owner_kind IS NOT OLD.owner_kind OR NEW.owner_id IS NOT OLD.owner_id
            ) AND NEW.fencing_token <= OLD.fencing_token) OR
            (OLD.owner_kind IS NOT NULL
                AND julianday(OLD.lease_expires_at) <= julianday('now')
                AND NEW.lease_expires_at IS NOT OLD.lease_expires_at
                AND NEW.fencing_token <= OLD.fencing_token)
        )
        BEGIN
            SELECT RAISE(ABORT, 'vector-work acquisition requires a higher fencing token');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_initial_snapshot_counts
        BEFORE INSERT ON embedding_migrations
        WHEN NEW.snapshot_items_total != 0 OR NEW.snapshot_items_done != 0
        BEGIN
            SELECT RAISE(ABORT, 'snapshot counts are derived from migration items');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_snapshot_counts_guard
        BEFORE UPDATE OF snapshot_items_total, snapshot_items_done ON embedding_migrations
        WHEN NEW.snapshot_items_total != (
            SELECT COUNT(*) FROM embedding_migration_items
            WHERE migration_id = NEW.id AND phase = 'snapshot'
              AND snapshot_generation = NEW.snapshot_generation
        ) OR NEW.snapshot_items_done != (
            SELECT COUNT(*) FROM embedding_migration_items
            WHERE migration_id = NEW.id AND phase = 'snapshot'
              AND snapshot_generation = NEW.snapshot_generation
              AND status IN ('succeeded', 'superseded')
        )
        BEGIN
            SELECT RAISE(ABORT, 'snapshot counts must match persisted migration items');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_snapshot_generation_counts
        AFTER UPDATE OF snapshot_generation ON embedding_migrations
        BEGIN
            UPDATE embedding_migrations
            SET snapshot_items_total = (
                    SELECT COUNT(*) FROM embedding_migration_items
                    WHERE migration_id = NEW.id AND phase = 'snapshot'
                      AND snapshot_generation = NEW.snapshot_generation
                ),
                snapshot_items_done = (
                    SELECT COUNT(*) FROM embedding_migration_items
                    WHERE migration_id = NEW.id AND phase = 'snapshot'
                      AND snapshot_generation = NEW.snapshot_generation
                      AND status IN ('succeeded', 'superseded')
                )
            WHERE id = NEW.id;
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_snapshot_generation_incomplete
        BEFORE UPDATE OF snapshot_generation ON embedding_migrations
        WHEN NEW.snapshot_generation != OLD.snapshot_generation
            AND NEW.snapshot_complete != 0
        BEGIN
            SELECT RAISE(ABORT, 'a new snapshot generation must start incomplete');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migration_items_snapshot_insert_counts
        AFTER INSERT ON embedding_migration_items
        WHEN NEW.phase = 'snapshot'
        BEGIN
            UPDATE embedding_migrations
            SET snapshot_items_total = (
                    SELECT COUNT(*) FROM embedding_migration_items
                    WHERE migration_id = NEW.migration_id AND phase = 'snapshot'
                      AND snapshot_generation = (
                          SELECT snapshot_generation FROM embedding_migrations
                          WHERE id = NEW.migration_id
                      )
                ),
                snapshot_items_done = (
                    SELECT COUNT(*) FROM embedding_migration_items
                    WHERE migration_id = NEW.migration_id AND phase = 'snapshot'
                      AND snapshot_generation = (
                          SELECT snapshot_generation FROM embedding_migrations
                          WHERE id = NEW.migration_id
                      )
                      AND status IN ('succeeded', 'superseded')
                ),
                updated_at = NEW.updated_at
            WHERE id = NEW.migration_id;
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migration_items_snapshot_update_counts
        AFTER UPDATE OF migration_id, phase, snapshot_generation, status
        ON embedding_migration_items
        WHEN OLD.phase = 'snapshot' OR NEW.phase = 'snapshot'
        BEGIN
            UPDATE embedding_migrations
            SET snapshot_items_total = (
                    SELECT COUNT(*) FROM embedding_migration_items
                    WHERE migration_id = OLD.migration_id AND phase = 'snapshot'
                      AND snapshot_generation = (
                          SELECT snapshot_generation FROM embedding_migrations
                          WHERE id = OLD.migration_id
                      )
                ),
                snapshot_items_done = (
                    SELECT COUNT(*) FROM embedding_migration_items
                    WHERE migration_id = OLD.migration_id AND phase = 'snapshot'
                      AND snapshot_generation = (
                          SELECT snapshot_generation FROM embedding_migrations
                          WHERE id = OLD.migration_id
                      )
                      AND status IN ('succeeded', 'superseded')
                )
            WHERE id = OLD.migration_id;
            UPDATE embedding_migrations
            SET snapshot_items_total = (
                    SELECT COUNT(*) FROM embedding_migration_items
                    WHERE migration_id = NEW.migration_id AND phase = 'snapshot'
                      AND snapshot_generation = (
                          SELECT snapshot_generation FROM embedding_migrations
                          WHERE id = NEW.migration_id
                      )
                ),
                snapshot_items_done = (
                    SELECT COUNT(*) FROM embedding_migration_items
                    WHERE migration_id = NEW.migration_id AND phase = 'snapshot'
                      AND snapshot_generation = (
                          SELECT snapshot_generation FROM embedding_migrations
                          WHERE id = NEW.migration_id
                      )
                      AND status IN ('succeeded', 'superseded')
                ),
                updated_at = NEW.updated_at
            WHERE id = NEW.migration_id;
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migration_items_snapshot_delete_counts
        AFTER DELETE ON embedding_migration_items
        WHEN OLD.phase = 'snapshot'
        BEGIN
            UPDATE embedding_migrations
            SET snapshot_items_total = (
                    SELECT COUNT(*) FROM embedding_migration_items
                    WHERE migration_id = OLD.migration_id AND phase = 'snapshot'
                      AND snapshot_generation = (
                          SELECT snapshot_generation FROM embedding_migrations
                          WHERE id = OLD.migration_id
                      )
                ),
                snapshot_items_done = (
                    SELECT COUNT(*) FROM embedding_migration_items
                    WHERE migration_id = OLD.migration_id AND phase = 'snapshot'
                      AND snapshot_generation = (
                          SELECT snapshot_generation FROM embedding_migrations
                          WHERE id = OLD.migration_id
                      )
                      AND status IN ('succeeded', 'superseded')
                )
            WHERE id = OLD.migration_id;
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migration_items_snapshot_generation
        BEFORE INSERT ON embedding_migration_items
        WHEN NEW.phase = 'snapshot' AND NEW.snapshot_generation != (
            SELECT snapshot_generation FROM embedding_migrations WHERE id = NEW.migration_id
        )
        BEGIN
            SELECT RAISE(ABORT, 'snapshot item generation must match its migration');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migration_items_snapshot_generation_update
        BEFORE UPDATE OF migration_id, phase, snapshot_generation ON embedding_migration_items
        WHEN NEW.phase = 'snapshot' AND NEW.snapshot_generation != (
            SELECT snapshot_generation FROM embedding_migrations WHERE id = NEW.migration_id
        )
        BEGIN
            SELECT RAISE(ABORT, 'snapshot item generation must match its migration');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migration_items_completed_insert
        BEFORE INSERT ON embedding_migration_items
        WHEN (SELECT state FROM embedding_migrations WHERE id = NEW.migration_id) = 'completed'
        BEGIN
            SELECT RAISE(ABORT, 'completed migration items are immutable');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migration_items_completed_update
        BEFORE UPDATE OF migration_id, phase, snapshot_generation, event_sequence, status
        ON embedding_migration_items
        WHEN
            (SELECT state FROM embedding_migrations WHERE id = OLD.migration_id) = 'completed'
            OR (SELECT state FROM embedding_migrations WHERE id = NEW.migration_id) = 'completed'
        BEGIN
            SELECT RAISE(ABORT, 'completed migration items are immutable');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migration_items_completed_delete
        BEFORE DELETE ON embedding_migration_items
        WHEN (SELECT state FROM embedding_migrations WHERE id = OLD.migration_id) = 'completed'
        BEGIN
            SELECT RAISE(ABORT, 'completed migration items are immutable');
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_embedding_migrations_completion_guard
        BEFORE UPDATE OF state ON embedding_migrations
        WHEN NEW.state = 'completed' AND (
            NEW.snapshot_complete != 1 OR
            NEW.snapshot_items_done != NEW.snapshot_items_total OR
            EXISTS (
                SELECT 1 FROM embedding_migration_items
                WHERE migration_id = NEW.id
                  AND status NOT IN ('succeeded', 'superseded')
            )
        )
        BEGIN
            SELECT RAISE(ABORT, 'migration cannot complete with unfinished work');
        END
        """
    )


def _drop_triggers() -> None:
    for name in (
        "trg_embedding_migrations_no_delete",
        "trg_embedding_migrations_no_replace",
        "trg_document_vector_claims_no_delete",
        "trg_document_vector_claims_no_replace",
        "trg_embedding_migrations_fencing_monotonic",
        "trg_embedding_migrations_fencing_acquisition",
        "trg_document_vector_claims_fencing_monotonic",
        "trg_document_vector_claims_fencing_acquisition",
        "trg_embedding_migrations_initial_snapshot_counts",
        "trg_embedding_migrations_snapshot_counts_guard",
        "trg_embedding_migrations_snapshot_generation_counts",
        "trg_embedding_migrations_snapshot_generation_incomplete",
        "trg_embedding_migration_items_snapshot_insert_counts",
        "trg_embedding_migration_items_snapshot_update_counts",
        "trg_embedding_migration_items_snapshot_delete_counts",
        "trg_embedding_migration_items_snapshot_generation",
        "trg_embedding_migration_items_snapshot_generation_update",
        "trg_embedding_migration_items_completed_insert",
        "trg_embedding_migration_items_completed_update",
        "trg_embedding_migration_items_completed_delete",
        "trg_embedding_migrations_completion_guard",
    ):
        op.execute(f"DROP TRIGGER IF EXISTS {name}")


def downgrade() -> None:
    _drop_triggers()
    _rebuild_migration_items(ondelete="CASCADE")

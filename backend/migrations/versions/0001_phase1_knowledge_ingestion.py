import sqlalchemy as sa
from alembic import op
from sqlalchemy import inspect

revision = "0001_phase1"
down_revision = None
branch_labels = None
depends_on = None

CATEGORY_CHECK = (
    "category IN ('official_documentation', 'research_papers', 'engineering_blogs', "
    "'benchmarks', 'technical_articles', 'other')"
)


def upgrade() -> None:
    bind = op.get_bind()
    inspector = inspect(bind)
    if not inspector.has_table("schema_version"):
        op.create_table(
            "schema_version",
            sa.Column("id", sa.Integer(), primary_key=True),
            sa.Column("version", sa.String(length=32), nullable=False),
        )
        op.bulk_insert(
            sa.table(
                "schema_version",
                sa.column("id", sa.Integer()),
                sa.column("version", sa.String(32)),
            ),
            [{"id": 1, "version": "0.1.0"}],
        )

    op.create_table(
        "sources",
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column("name", sa.String(length=160), nullable=False),
        sa.Column("url", sa.String(length=2048), nullable=False),
        sa.Column("normalized_url", sa.String(length=2048), nullable=False),
        sa.Column("description", sa.String(length=2000)),
        sa.Column("category", sa.String(length=40), nullable=False),
        sa.Column("source_type", sa.String(length=32), nullable=False),
        sa.Column("enabled", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.String(length=32), nullable=False),
        sa.Column("updated_at", sa.String(length=32), nullable=False),
        sa.Column("last_ingested_at", sa.String(length=32)),
        sa.Column("last_run_status", sa.String(length=20)),
        sa.Column("last_run_error_code", sa.String(length=40)),
        sa.CheckConstraint(CATEGORY_CHECK, name="ck_sources_category"),
        sa.CheckConstraint("source_type = 'web_page'", name="ck_sources_type"),
        sa.UniqueConstraint("normalized_url", name="uq_sources_normalized_url"),
    )
    op.create_index("ix_sources_category_enabled", "sources", ["category", "enabled"])

    op.create_table(
        "documents",
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column("source_id", sa.String(length=36), nullable=True),
        sa.Column("original_url", sa.String(length=2048), nullable=False),
        sa.Column("normalized_url", sa.String(length=2048), nullable=False),
        sa.Column("final_url", sa.String(length=2048), nullable=False),
        sa.Column("canonical_url", sa.String(length=2048)),
        sa.Column("title", sa.String(length=500), nullable=False),
        sa.Column("description", sa.String(length=2000)),
        sa.Column("content", sa.Text(), nullable=False),
        sa.Column("content_truncated", sa.Boolean(), nullable=False),
        sa.Column("category", sa.String(length=40), nullable=False),
        sa.Column("published_at", sa.String(length=32)),
        sa.Column("retrieved_at", sa.String(length=32), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("chunk_count", sa.Integer(), nullable=False),
        sa.Column("char_count", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.String(length=32), nullable=False),
        sa.Column("updated_at", sa.String(length=32), nullable=False),
        sa.CheckConstraint(CATEGORY_CHECK, name="ck_documents_category"),
        sa.CheckConstraint("status IN ('ready', 'failed')", name="ck_documents_status"),
        sa.ForeignKeyConstraint(["source_id"], ["sources.id"], ondelete="SET NULL"),
        sa.UniqueConstraint("normalized_url", name="uq_documents_normalized_url"),
    )
    op.create_index("ix_documents_source_category", "documents", ["source_id", "category"])
    op.create_index("ix_documents_category_status", "documents", ["category", "status"])

    op.create_table(
        "chunks",
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column("document_id", sa.String(length=36), nullable=False),
        sa.Column("chunk_index", sa.Integer(), nullable=False),
        sa.Column("text", sa.Text(), nullable=False),
        sa.Column("char_count", sa.Integer(), nullable=False),
        sa.Column("token_estimate", sa.Integer(), nullable=False),
        sa.Column("heading_path", sa.String(length=1000), nullable=False),
        sa.Column("start_offset", sa.Integer(), nullable=False),
        sa.Column("end_offset", sa.Integer(), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.ForeignKeyConstraint(["document_id"], ["documents.id"], ondelete="CASCADE"),
        sa.UniqueConstraint("document_id", "chunk_index", name="uq_chunks_document_index"),
    )
    op.create_index("ix_chunks_document_id", "chunks", ["document_id"])

    op.create_table(
        "ingestion_runs",
        sa.Column("id", sa.String(length=36), primary_key=True),
        sa.Column("source_id", sa.String(length=36), nullable=True),
        sa.Column("document_id", sa.String(length=36), nullable=True),
        sa.Column("requested_url", sa.String(length=2048), nullable=False),
        sa.Column("url_key", sa.String(length=2048), nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column("duplicate", sa.Boolean(), nullable=False),
        sa.Column("error_code", sa.String(length=40)),
        sa.Column("error_message", sa.String(length=300)),
        sa.Column("created_at", sa.String(length=32), nullable=False),
        sa.Column("started_at", sa.String(length=32)),
        sa.Column("finished_at", sa.String(length=32)),
        sa.Column("chunks_created", sa.Integer(), nullable=False),
        sa.Column("content_hash", sa.String(length=64)),
        sa.Column("previous_content_hash", sa.String(length=64)),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'succeeded', 'unchanged', 'failed')",
            name="ck_ingestion_runs_status",
        ),
        sa.ForeignKeyConstraint(["source_id"], ["sources.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["document_id"], ["documents.id"], ondelete="SET NULL"),
    )
    op.create_index("ix_ingestion_runs_source_id", "ingestion_runs", ["source_id"])
    op.create_index("ix_ingestion_runs_status_created", "ingestion_runs", ["status", "created_at"])
    op.create_index(
        "uq_ingestion_runs_active_url_key",
        "ingestion_runs",
        ["url_key"],
        unique=True,
        sqlite_where=sa.text("status IN ('pending', 'running')"),
    )


def downgrade() -> None:
    op.drop_index("uq_ingestion_runs_active_url_key", table_name="ingestion_runs")
    op.drop_index("ix_ingestion_runs_status_created", table_name="ingestion_runs")
    op.drop_index("ix_ingestion_runs_source_id", table_name="ingestion_runs")
    op.drop_table("ingestion_runs")
    op.drop_index("ix_chunks_document_id", table_name="chunks")
    op.drop_table("chunks")
    op.drop_index("ix_documents_category_status", table_name="documents")
    op.drop_index("ix_documents_source_category", table_name="documents")
    op.drop_table("documents")
    op.drop_index("ix_sources_category_enabled", table_name="sources")
    op.drop_table("sources")

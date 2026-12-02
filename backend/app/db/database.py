from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import Engine, create_engine, event, text


def create_database_engine(database_url: str) -> Engine:
    engine = create_engine(
        database_url,
        connect_args={"check_same_thread": False, "timeout": 10},
    )

    @event.listens_for(engine, "connect")
    def configure_sqlite(dbapi_connection, _connection_record) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute("PRAGMA busy_timeout=10000")
        cursor.close()

    return engine


def initialize_database(engine: Engine) -> None:
    if engine.dialect.name == "sqlite" and engine.url.database != ":memory:":
        with engine.connect() as connection:
            connection.execute(text("PRAGMA journal_mode=WAL"))
    config = Config()
    migration_path = Path(__file__).resolve().parents[2] / "migrations"
    config.set_main_option("script_location", str(migration_path))
    config.attributes["connection"] = engine.connect()
    try:
        command.upgrade(config, "head")
    except Exception as exc:
        raise RuntimeError(
            "Database migrations failed; application startup cannot continue."
        ) from exc
    finally:
        config.attributes["connection"].close()


def check_database(engine: Engine) -> bool:
    with engine.connect() as connection:
        return connection.execute(text("SELECT 1")).scalar_one() == 1

from sqlalchemy import Column, Engine, Integer, MetaData, String, Table, create_engine, text

metadata = MetaData()
schema_version = Table(
    "schema_version",
    metadata,
    Column("id", Integer, primary_key=True),
    Column("version", String(32), nullable=False),
)


def create_database_engine(database_url: str) -> Engine:
    return create_engine(database_url, connect_args={"check_same_thread": False})


def initialize_database(engine: Engine) -> None:
    metadata.create_all(engine)
    with engine.begin() as connection:
        exists = connection.execute(text("SELECT 1 FROM schema_version LIMIT 1")).first()
        if exists is None:
            connection.execute(schema_version.insert().values(id=1, version="0.1.0"))


def check_database(engine: Engine) -> bool:
    with engine.connect() as connection:
        return connection.execute(text("SELECT 1")).scalar_one() == 1

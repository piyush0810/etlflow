"""Sinks. Both are idempotent (upsert-by-key) so replayed Kafka events
never create duplicates — a hard requirement for at-least-once delivery."""
from abc import ABC, abstractmethod

from sqlalchemy import MetaData, Table
from sqlalchemy.engine import Engine


class Sink(ABC):
    name: str = "sink"

    @abstractmethod
    def upsert(self, records: list[dict], key: str) -> int:
        """Idempotently write records; return count written."""


class MongoSink(Sink):
    """Works with any pymongo-compatible collection (incl. mongomock)."""

    name = "mongo"

    def __init__(self, collection):
        self.collection = collection

    def upsert(self, records: list[dict], key: str) -> int:
        count = 0
        for rec in records:
            self.collection.replace_one({key: rec[key]}, rec, upsert=True)
            count += 1
        return count


class PostgresSink(Sink):
    """INSERT ... ON CONFLICT DO UPDATE via SQLAlchemy.

    Uses the engine's dialect-specific insert, so the same class also runs
    against SQLite in tests (both support ON CONFLICT)."""

    name = "postgres"

    def __init__(self, engine: Engine, table_name: str):
        self.engine = engine
        meta = MetaData()
        self.table = Table(table_name, meta, autoload_with=engine)

    def _insert_stmt(self):
        dialect = self.engine.dialect.name
        if dialect == "postgresql":
            from sqlalchemy.dialects.postgresql import insert
        elif dialect == "sqlite":
            from sqlalchemy.dialects.sqlite import insert
        else:
            raise ValueError(f"PostgresSink: unsupported dialect '{dialect}'")
        return insert

    def upsert(self, records: list[dict], key: str) -> int:
        if not records:
            return 0
        insert = self._insert_stmt()
        cols = {c.name for c in self.table.columns}
        with self.engine.begin() as conn:
            for rec in records:
                rec = {k: v for k, v in rec.items() if k in cols}
                stmt = insert(self.table).values(**rec)
                update_cols = {k: stmt.excluded[k] for k in rec if k != key}
                stmt = stmt.on_conflict_do_update(
                    index_elements=[key], set_=update_cols)
                conn.execute(stmt)
        return len(records)

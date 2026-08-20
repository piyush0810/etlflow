"""Incremental SQL source extraction (CDC-lite).

Uses a monotonic watermark column (e.g. updated_at or an auto-increment id)
so each run extracts only rows changed since the previous run — the batch
equivalent of a change-data-capture stream.
"""
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine


@dataclass
class SourceTable:
    table: str
    primary_key: str
    watermark_column: str            # monotonically increasing (id / updated_at)


class SqlSource:
    """Reads changed rows from a SQL database via SQLAlchemy (works with
    MySQL, Postgres, SQLite — dialect comes from the engine URL)."""

    def __init__(self, engine: Engine, watermark_store: dict[str, Any] | None = None):
        self.engine = engine
        # In production this store is a small state table / Redis key.
        self.watermarks: dict[str, Any] = watermark_store if watermark_store is not None else {}

    def extract(self, source: SourceTable, batch_size: int = 1000) -> list[dict]:
        last = self.watermarks.get(source.table)
        where = f"WHERE {source.watermark_column} > :last" if last is not None else ""
        query = text(
            f"SELECT * FROM {source.table} {where} "
            f"ORDER BY {source.watermark_column} ASC LIMIT :limit")

        params: dict[str, Any] = {"limit": batch_size}
        if last is not None:
            params["last"] = last

        with self.engine.connect() as conn:
            rows = [dict(r._mapping) for r in conn.execute(query, params)]

        if rows:
            self.watermarks[source.table] = rows[-1][source.watermark_column]
        return rows

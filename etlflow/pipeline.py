"""The sync pipeline: SQL source -> Kafka -> transform -> Mongo + Postgres.

DAG shape (one micro-batch run):

    extract ──► publish ──► consume ──► transform ──┬──► load_mongo ──┐
                                                    └──► load_postgres ─┴─► reconcile
"""
from datetime import datetime, timezone
from typing import Callable

from etlflow.brokers.broker import Broker
from etlflow.dag import DAG
from etlflow.sinks.sinks import Sink
from etlflow.source import SourceTable, SqlSource


def default_transform(record: dict) -> dict:
    """Clean/reshape a raw row into the canonical document shape.
    Replace with domain logic; kept deliberately simple here."""
    out = {k: v for k, v in record.items() if v is not None}
    for k, v in list(out.items()):
        if isinstance(v, str):
            out[k] = v.strip()
        if isinstance(v, datetime):
            out[k] = v.isoformat()
    out["_synced_at"] = datetime.now(timezone.utc).isoformat()
    return out


def build_sync_dag(source: SqlSource, table: SourceTable, broker: Broker,
                   mongo_sink: Sink, postgres_sink: Sink,
                   transform: Callable[[dict], dict] = default_transform,
                   topic: str | None = None, batch_size: int = 1000) -> DAG:
    topic = topic or f"cdc.{table.table}"

    def extract():
        rows = source.extract(table, batch_size=batch_size)
        return rows

    def publish(extract):
        for row in extract:
            broker.publish(topic, key=str(row[table.primary_key]),
                           event={"op": "upsert", "table": table.table, "row": row})
        return len(extract)

    def consume(publish):
        return broker.consume(topic, max_events=batch_size)

    def transform_node(consume):
        return [transform(e["row"]) for e in consume]

    def load_mongo(transform):
        return mongo_sink.upsert(transform, key=table.primary_key)

    def load_postgres(transform):
        return postgres_sink.upsert(transform, key=table.primary_key)

    def reconcile(load_mongo, load_postgres, consume):
        """Row-count reconciliation across sinks — the cheapest data-quality
        gate that catches most partial-load bugs."""
        expected = len(consume)
        if not (load_mongo == load_postgres == expected):
            raise ValueError(
                f"count mismatch: consumed={expected} "
                f"mongo={load_mongo} postgres={load_postgres}")
        return {"synced": expected}

    dag = DAG(f"sync_{table.table}")
    dag.add("extract", extract, retries=2)
    dag.add("publish", publish, depends_on=["extract"], retries=2)
    dag.add("consume", consume, depends_on=["publish"])
    dag.add("transform", transform_node, depends_on=["consume"])
    dag.add("load_mongo", load_mongo, depends_on=["transform"], retries=2)
    dag.add("load_postgres", load_postgres, depends_on=["transform"], retries=2)
    dag.add("reconcile", reconcile,
            depends_on=["load_mongo", "load_postgres", "consume"])
    return dag

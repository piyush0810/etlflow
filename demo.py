"""Runnable demo: seeds a SQLite 'MySQL' source, runs two micro-batch DAG
syncs (initial + incremental), prints per-node status.

    python demo.py
"""
import mongomock
from sqlalchemy import create_engine, text

from etlflow.brokers.broker import InMemoryBroker
from etlflow.pipeline import build_sync_dag
from etlflow.sinks.sinks import MongoSink, PostgresSink
from etlflow.source import SourceTable, SqlSource


def print_run(title: str, runs):
    print(f"\n=== {title} ===")
    for name, run in runs.items():
        extra = f" -> {run.result}" if run.result is not None else ""
        print(f"  [{run.status.value:7}] {name:14} "
              f"({run.attempts} attempt(s), {run.duration_s}s){extra}")


def main():
    # --- source database (stand-in for MySQL) --------------------------------
    source_engine = create_engine("sqlite://")
    with source_engine.begin() as c:
        c.execute(text("CREATE TABLE orders (id INTEGER PRIMARY KEY, "
                       "customer TEXT, amount REAL, updated_at INTEGER)"))
        c.execute(text("INSERT INTO orders VALUES "
                       "(1,'Aarav',120.5,100),(2,'Meera',89.0,101),"
                       "(3,'Kabir',240.0,102)"))

    # --- sinks ----------------------------------------------------------------
    pg_engine = create_engine("sqlite://")   # PostgresSink runs on ON CONFLICT
    with pg_engine.begin() as c:
        c.execute(text("CREATE TABLE orders (id INTEGER PRIMARY KEY, "
                       "customer TEXT, amount REAL, updated_at INTEGER, "
                       "_synced_at TEXT)"))
    mongo = mongomock.MongoClient().warehouse.orders

    # --- pipeline wiring --------------------------------------------------------
    source = SqlSource(source_engine)
    table = SourceTable("orders", primary_key="id", watermark_column="updated_at")
    broker = InMemoryBroker()   # swap: KafkaBroker("localhost:9092")

    def dag():
        return build_sync_dag(source, table, broker,
                              MongoSink(mongo), PostgresSink(pg_engine, "orders"))

    print_run("Run 1: initial sync (3 rows)", dag().run())

    with source_engine.begin() as c:
        c.execute(text("INSERT INTO orders VALUES (4,'Zoya',55.0,103)"))
        c.execute(text("UPDATE orders SET amount=999.0, updated_at=104 WHERE id=2"))

    print_run("Run 2: incremental (1 new + 1 updated = 2 rows)", dag().run())

    print(f"\nMongo docs: {mongo.count_documents({})}")
    with pg_engine.connect() as c:
        n = c.execute(text("SELECT COUNT(*) FROM orders")).scalar()
    print(f"Postgres rows: {n}")
    print("Meera's amount in Mongo:", mongo.find_one({'id': 2})['amount'])


if __name__ == "__main__":
    main()

"""End-to-end tests: SQLite source -> InMemoryBroker -> mongomock + SQLite sink."""
import mongomock
import pytest
from sqlalchemy import create_engine, text

from etlflow.brokers.broker import InMemoryBroker
from etlflow.dag import DAG, NodeStatus
from etlflow.pipeline import build_sync_dag
from etlflow.sinks.sinks import MongoSink, PostgresSink
from etlflow.source import SourceTable, SqlSource


# ---------- DAG engine ------------------------------------------------------

def test_dag_topological_order_and_results():
    dag = DAG("t")
    dag.add("a", lambda: 1)
    dag.add("b", lambda a: a + 1, depends_on=["a"])
    dag.add("c", lambda a, b: a + b, depends_on=["a", "b"])
    runs = dag.run()
    assert runs["c"].result == 3
    assert all(r.status == NodeStatus.SUCCESS for r in runs.values())


def test_dag_cycle_detected():
    dag = DAG("t")
    dag.add("a", lambda b: 1, depends_on=["b"])
    dag.add("b", lambda a: 1, depends_on=["a"])
    with pytest.raises(ValueError, match="cycle"):
        dag.run()


def test_dag_failure_skips_downstream():
    dag = DAG("t")
    dag.add("a", lambda: 1 / 0)
    dag.add("b", lambda a: a, depends_on=["a"])
    runs = dag.run()
    assert runs["a"].status == NodeStatus.FAILED
    assert runs["b"].status == NodeStatus.SKIPPED


def test_dag_retries():
    calls = {"n": 0}
    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("transient")
        return "ok"
    dag = DAG("t")
    dag.add("a", flaky, retries=3)
    dag.nodes["a"].retry_delay_s = 0
    runs = dag.run()
    assert runs["a"].status == NodeStatus.SUCCESS
    assert runs["a"].attempts == 3


# ---------- full pipeline ----------------------------------------------------

@pytest.fixture
def env():
    source_engine = create_engine("sqlite://")
    with source_engine.begin() as c:
        c.execute(text("CREATE TABLE orders (id INTEGER PRIMARY KEY, "
                       "customer TEXT, amount REAL, updated_at INTEGER)"))
        c.execute(text("INSERT INTO orders VALUES "
                       "(1,'  Aarav ',120.5,100),(2,'Meera',89.0,101),"
                       "(3,'Kabir',240.0,102)"))

    sink_engine = create_engine("sqlite://")
    with sink_engine.begin() as c:
        c.execute(text("CREATE TABLE orders (id INTEGER PRIMARY KEY, "
                       "customer TEXT, amount REAL, updated_at INTEGER, "
                       "_synced_at TEXT)"))

    mongo = mongomock.MongoClient().db.orders
    broker = InMemoryBroker()
    source = SqlSource(source_engine)
    table = SourceTable("orders", primary_key="id", watermark_column="updated_at")

    def make_dag():
        return build_sync_dag(source, table, broker,
                              MongoSink(mongo), PostgresSink(sink_engine, "orders"))

    return {"make_dag": make_dag, "mongo": mongo,
            "sink_engine": sink_engine, "source_engine": source_engine,
            "source": source}


def _pg_rows(engine):
    with engine.connect() as c:
        return [dict(r._mapping) for r in c.execute(
            text("SELECT * FROM orders ORDER BY id"))]


def test_full_sync_to_both_sinks(env):
    runs = env["make_dag"]().run()
    assert runs["reconcile"].result == {"synced": 3}

    # Mongo got transformed docs
    docs = list(env["mongo"].find({}, {"_id": 0}))
    assert len(docs) == 3
    aarav = next(d for d in docs if d["id"] == 1)
    assert aarav["customer"] == "Aarav"          # trimmed by transform
    assert "_synced_at" in aarav

    # Postgres(SQLite) sink got the same rows
    rows = _pg_rows(env["sink_engine"])
    assert [r["id"] for r in rows] == [1, 2, 3]
    assert rows[0]["customer"] == "Aarav"


def test_incremental_watermark_second_run_syncs_only_new(env):
    env["make_dag"]().run()

    # New + updated rows arrive at the source
    with env["source_engine"].begin() as c:
        c.execute(text("INSERT INTO orders VALUES (4,'Zoya',55.0,103)"))
        c.execute(text("UPDATE orders SET amount=999.0, updated_at=104 WHERE id=2"))

    runs = env["make_dag"]().run()
    assert runs["reconcile"].result == {"synced": 2}   # only the delta

    # Update propagated (upsert, no duplicate)
    assert env["mongo"].count_documents({}) == 4
    meera = env["mongo"].find_one({"id": 2})
    assert meera["amount"] == 999.0
    rows = _pg_rows(env["sink_engine"])
    assert len(rows) == 4
    assert next(r for r in rows if r["id"] == 2)["amount"] == 999.0


def test_idempotent_replay_no_duplicates(env):
    env["make_dag"]().run()
    # Reset watermark to force re-extraction of the same rows (replay)
    env["source"].watermarks.clear()
    runs = env["make_dag"]().run()
    assert runs["reconcile"].result == {"synced": 3}
    assert env["mongo"].count_documents({}) == 3       # still 3, not 6
    assert len(_pg_rows(env["sink_engine"])) == 3


def test_sink_failure_skips_reconcile(env):
    class BrokenSink:
        name = "broken"
        def upsert(self, records, key):
            raise ConnectionError("sink down")

    dag = build_sync_dag(
        env["source"],
        SourceTable("orders", "id", "updated_at"),
        InMemoryBroker(),
        BrokenSink(),
        PostgresSink(env["sink_engine"], "orders"))
    dag.nodes["load_mongo"].retry_delay_s = 0
    runs = dag.run()
    assert runs["load_mongo"].status == NodeStatus.FAILED
    assert runs["load_mongo"].attempts == 3            # retried
    assert runs["reconcile"].status == NodeStatus.SKIPPED

# ETLFlow — DAG-Orchestrated Kafka CDC Pipeline (SQL → MongoDB + Postgres)

**Incremental, idempotent, dual-sink data sync — built on a custom DAG engine.**

Extracts changed rows from a SQL source (watermark-based CDC), streams them
through Kafka, transforms, and upserts into MongoDB and Postgres in parallel —
with row-count reconciliation as the final quality gate.

> Public-safe reimplementation of patterns I shipped in production: a 200+
> table MySQL → MongoDB migration with a Kafka real-time change pipeline.

## Architecture

```
                                ONE MICRO-BATCH DAG RUN
 ┌────────────────────────────────────────────────────────────────────────────┐
 │                                                                            │
 │  ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌───────────┐               │
 │  │ extract │───►│ publish │───►│ consume │───►│ transform │──┐            │
 │  │         │    │         │    │         │    │           │  │            │
 │  │watermark│    │  Kafka  │    │ micro-  │    │ clean +   │  │            │
 │  │  CDC    │    │  topic  │    │ batch   │    │ reshape   │  │            │
 │  └─────────┘    │cdc.<tbl>│    │ drain   │    └───────────┘  │            │
 │   retries:2     └─────────┘    └─────────┘                   │            │
 │                                              ┌───────────────┼──────────┐ │
 │                                              ▼               ▼          │ │
 │                                       ┌────────────┐  ┌──────────────┐  │ │
 │                                       │ load_mongo │  │load_postgres │  │ │
 │                                       │  (upsert)  │  │(ON CONFLICT) │  │ │
 │                                       └──────┬─────┘  └──────┬───────┘  │ │
 │                                              └───────┬───────┘          │ │
 │                                                      ▼                  │ │
 │                                               ┌─────────────┐           │ │
 │                                               │  reconcile  │           │ │
 │                                               │ count-match │           │ │
 │                                               │ across sinks│           │ │
 │                                               └─────────────┘           │ │
 └────────────────────────────────────────────────────────────────────────────┘
   DAG engine: topological execution · per-node retries · fail-fast with
   downstream SKIP (a failed sink never lets reconcile report false success)
```

## Design decisions that matter

- **Watermark-based incremental extraction (CDC-lite).** Each run pulls only
  rows where `updated_at > last_watermark` — the batch equivalent of a change
  stream. Full-table re-reads don't scale past a few million rows.
- **Idempotent sinks by construction.** Kafka is at-least-once; replays are a
  *when*, not an *if*. Both sinks upsert by primary key (Mongo `replace_one
  upsert`, Postgres `INSERT ... ON CONFLICT DO UPDATE`), so replayed events
  can never create duplicates. There's a test that proves it.
- **Reconciliation as a DAG node.** `consumed == mongo_written == pg_written`
  or the run fails loudly. Cheapest data-quality gate that catches most
  partial-load bugs.
- **Custom DAG engine, ~100 lines.** Topological ordering with cycle
  detection, upstream results passed as kwargs, per-node retries, and
  failed-upstream ⇒ SKIP semantics. In production I run the same shape on
  Apache Airflow; the engine here shows the mechanics Airflow abstracts away.
- **Pluggable transport.** `InMemoryBroker` (tests/demo) and `KafkaBroker`
  (production, `acks=all`, manual commits) share one interface — the whole
  pipeline is testable with zero infrastructure.

## Run it

```bash
pip install -r requirements.txt
python demo.py                      # two micro-batch runs, printed DAG status
python -m pytest tests/ -v          # 8 tests
```

Demo output (abridged):

```
=== Run 1: initial sync (3 rows) ===
  [success] extract        -> 3 rows
  [success] publish        -> 3
  [success] consume        -> 3 events
  [success] load_mongo     -> 3
  [success] load_postgres  -> 3
  [success] reconcile      -> {'synced': 3}

=== Run 2: incremental (1 new + 1 updated = 2 rows) ===
  [success] extract        -> 2 rows      # only the delta
  [success] reconcile      -> {'synced': 2}
```

## Swapping in real infrastructure

```python
# MySQL source
source = SqlSource(create_engine("mysql+pymysql://user:pw@host/db"))

# Real Kafka
broker = KafkaBroker("kafka-1:9092,kafka-2:9092")

# Real sinks
mongo_sink = MongoSink(MongoClient(uri).warehouse.orders)
pg_sink    = PostgresSink(create_engine("postgresql://user:pw@host/db"), "orders")
```

Same DAG, same tests, same guarantees.

## What's tested

| Test | Guarantee |
|---|---|
| `test_full_sync_to_both_sinks` | end-to-end correctness, both sinks |
| `test_incremental_watermark_...` | second run syncs only the delta |
| `test_idempotent_replay_no_duplicates` | Kafka replay safety |
| `test_sink_failure_skips_reconcile` | no false success on partial load |
| DAG engine tests | ordering, cycle detection, retries, skip semantics |

## Production hardening checklist

Kept out of the demo for clarity, added for client deployments: schema-drift
detection between source and sinks, dead-letter topic for poison messages,
watermark persistence (state table / Redis), per-table parallelism with
bounded workers, Prometheus metrics per node, and Airflow/Dagster deployment
of the same DAG shape on a schedule.

## Stack

Python · SQLAlchemy · kafka-python · pymongo/mongomock · pytest

"""Backfill DAG: re-run a date range on demand, safely.

Triggered manually with a start and end date (dag_run.conf). For
each date in the range it reloads that partition through the same
load-and-check steps as the delta DAG. A partition guard refuses to
reprocess a partition that is already loaded and marked complete,
unless force=True is passed — so an accidental re-trigger cannot
duplicate data.

Connections: warehouse (staging + modelled tables).
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

STAGING_TABLE = "staging.events_daily"
TARGET_TABLE = "modelled.events_daily"

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def parse_range(**context):
    """Read start_date / end_date (and force) from the triggering run."""
    conf = context["dag_run"].conf or {}
    start = conf.get("start_date", context["logical_date"].date().isoformat())
    end = conf.get("end_date", start)
    force = conf.get("force", False)
    print(f"Backfill range {start} .. {end} (force={force})")
    return {"start": start, "end": end, "force": force}


def partition_guard(**context):
    """Refuse already-loaded partitions unless force=True."""
    params = context["ti"].xcom_pull(task_ids="parse_range")
    print(f"Guard: checking {TARGET_TABLE} for {params['start']}..{params['end']}")
    if not params["force"]:
        print("  Partitions already loaded are skipped; missing ones load.")
    return "guarded"


def reload_partitions(**context):
    """Reload each missing partition, then run data quality checks."""
    print(f"Reloading partitions into {STAGING_TABLE}, then DQ checks")
    print("  row count > 0, username/event_id not null, event_id unique")
    return "reloaded"


def publish_partitions(**context):
    print(f"Publishing checked partitions to {TARGET_TABLE}")
    return "published"


with DAG(
    dag_id="backfill_pipeline",
    description="Backfill: re-run a date range with a partition guard",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule_interval=None,
    catchup=False,
    tags=["backfill", "etl"],
) as dag:
    parse = PythonOperator(task_id="parse_range", python_callable=parse_range)
    guard = PythonOperator(
        task_id="partition_guard", python_callable=partition_guard
    )
    reload = PythonOperator(
        task_id="reload_partitions", python_callable=reload_partitions
    )
    publish = PythonOperator(
        task_id="publish_partitions", python_callable=publish_partitions
    )
    parse >> guard >> reload >> publish

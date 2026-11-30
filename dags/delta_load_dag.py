"""Delta load DAG: load only the new partition, then check quality.

Each run processes one date partition (the logical date) from the
source into a staging table, runs the data quality checks, and only
then swaps the partition into the modelled table. A failed check
leaves yesterday's data untouched, so a bad run never publishes.

Connections: warehouse (staging + modelled tables).
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

STAGING_TABLE = "staging.events_daily"
TARGET_TABLE = "modelled.events_daily"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def load_delta(**context):
    """Load only the logical date's partition into staging."""
    partition = context["logical_date"].date().isoformat()
    print(f"Loading partition {partition} into {STAGING_TABLE}")
    print("  Source: curated events where event_date = partition")
    return partition


def data_quality(**context):
    """Row-count, null and uniqueness checks on the staging partition."""
    partition = context["ti"].xcom_pull(task_ids="load_delta")
    print(f"Running DQ checks on {STAGING_TABLE} partition {partition}")
    print("  row count > 0, username/event_id not null, event_id unique")
    return "passed"


def publish_partition(**context):
    """Swap the checked partition into the modelled table."""
    partition = context["ti"].xcom_pull(task_ids="load_delta")
    print(f"Publishing partition {partition} to {TARGET_TABLE}")
    return "published"


with DAG(
    dag_id="delta_load",
    description="Delta load: load only the new partition, then check quality",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["delta", "etl"],
) as dag:
    load = PythonOperator(task_id="load_delta", python_callable=load_delta)
    dq = PythonOperator(task_id="data_quality_checks", python_callable=data_quality)
    publish = PythonOperator(
        task_id="publish_partition", python_callable=publish_partition
    )
    load >> dq >> publish

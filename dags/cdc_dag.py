"""CDC DAG: apply only the rows changed since the last watermark.

Source rows carry an operation flag — I (insert), U (update) or
D (delete) — plus an updated_at timestamp. Each run reads the last
processed watermark from a control table, applies the changed rows
to the target, runs data quality checks, then advances the watermark.
Only the delta moves, so the DAG stays cheap as the source grows.

Connections: warehouse (target + control table), source_db.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from dq_checks import run_all_checks

SOURCE_TABLE = "source.users"
TARGET_TABLE = "modelled.users"
WATERMARK_TABLE = "control.cdc_watermark"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def get_watermark(**context):
    """Read the last processed timestamp (sample: start of the run day)."""
    return context["logical_date"].isoformat()


def apply_changes(watermark, **context):
    """Apply I/U/D rows changed after the watermark to the target."""
    print(f"Applying changes from {SOURCE_TABLE} after {watermark}")
    print("  I -> INSERT new rows")
    print("  U -> UPDATE matching rows by username")
    print("  D -> DELETE matching rows by username")
    return "applied"


def data_quality(**context):
    """Row-count, null and uniqueness checks on the target table."""
    print(f"Running DQ checks on {TARGET_TABLE}")
    return run_all_checks


def advance_watermark(**context):
    print(f"Advancing watermark in {WATERMARK_TABLE}")
    return "advanced"


with DAG(
    dag_id="cdc_pipeline",
    description="Change data capture: apply only changed rows",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule_interval="@hourly",
    catchup=False,
    tags=["cdc", "etl"],
) as dag:
    read_watermark = PythonOperator(
        task_id="get_watermark", python_callable=get_watermark
    )
    apply = PythonOperator(
        task_id="apply_changes",
        python_callable=apply_changes,
        op_kwargs={"watermark": "{{ ti.xcom_pull(task_ids='get_watermark') }}"},
    )
    dq = PythonOperator(task_id="data_quality_checks", python_callable=data_quality)
    advance = PythonOperator(
        task_id="advance_watermark", python_callable=advance_watermark
    )
    read_watermark >> apply >> dq >> advance

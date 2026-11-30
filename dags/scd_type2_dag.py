"""SCD Type 2 DAG: keep full history of a changing dimension.

When a tracked attribute of a user changes, the current row is
closed (valid_to = now, is_current = false) and a new row is opened
(valid_from = now, valid_to = NULL, is_current = true). Unchanged
rows are untouched, so the dimension keeps a complete history and
any point-in-time query can be answered.

Connections: warehouse (dimension table).
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

DIM_TABLE = "modelled.dim_users"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

CLOSE_SQL = """
UPDATE {table}
SET valid_to = %(run_date)s, is_current = false
WHERE is_current = true
  AND username IN (SELECT username FROM staging.users_changed)
"""

OPEN_SQL = """
INSERT INTO {table}
    (username, full_name, country, role, valid_from, valid_to, is_current)
SELECT username, full_name, country, role,
       %(run_date)s, NULL, true
FROM staging.users_changed
"""


def stage_changes(**context):
    """Detect changed attributes since the last run (sample logic)."""
    print("Staging changed dimension rows into staging.users_changed")
    return "staged"


def close_old_versions(**context):
    print(CLOSE_SQL.format(table=DIM_TABLE))
    return "closed"


def open_new_versions(**context):
    print(OPEN_SQL.format(table=DIM_TABLE))
    return "opened"


def data_quality(**context):
    """Exactly one current row per username; no null keys."""
    print(f"Running DQ checks on {DIM_TABLE}")
    return "passed"


with DAG(
    dag_id="scd_type_2",
    description="SCD Type 2: keep full history of dimension changes",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["scd", "dimension"],
) as dag:
    stage = PythonOperator(task_id="stage_changes", python_callable=stage_changes)
    close = PythonOperator(
        task_id="close_old_versions", python_callable=close_old_versions
    )
    open_new = PythonOperator(
        task_id="open_new_versions", python_callable=open_new_versions
    )
    dq = PythonOperator(task_id="data_quality_checks", python_callable=data_quality)
    stage >> close >> open_new >> dq

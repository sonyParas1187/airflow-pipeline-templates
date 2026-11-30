# airflow-pipeline-templates

Apache Airflow DAG templates for the load patterns behind a production data platform — change data capture (CDC), slowly changing dimensions (SCD Type 2), delta loads and backfills — each with data quality checks built in. The DAGs run the same jobs as [spark-emr-s3-snowflake-pipeline](https://github.com/sonyParas1187/spark-emr-s3-snowflake-pipeline) and [kafka-kinesis-streaming-spark](https://github.com/sonyParas1187/kafka-kinesis-streaming-spark). All data here is fictional sample data; no real or employer data is used.

## DAGs

| DAG | File | What it does |
| --- | --- | --- |
| `cdc_pipeline` | `dags/cdc_dag.py` | Reads only rows changed since the last watermark (insert / update / delete) and applies them to the target |
| `scd_type_2` | `dags/scd_type2_dag.py` | Keeps full history: closes the old version of a changed row (`valid_to`, `is_current = false`) and opens a new one |
| `delta_load` | `dags/delta_load_dag.py` | Loads only the new delta for a date partition, then runs data quality checks before publishing |
| `backfill_pipeline` | `dags/backfill_dag.py` | Re-runs a date range on demand, with a guard that refuses to reprocess already-loaded partitions unless forced |

## Data quality checks

`dags/dq_checks.py` holds the checks every DAG runs before it publishes anything:

- **Row-count check** — the loaded table is not empty and the row count is within an expected range.
- **Null check** — key columns (`username`, `event_id`) contain no nulls.
- **Uniqueness check** — business keys are unique in the target after the load.
- **Freshness check** — the newest `event_ts` in the target is no older than the expected lag.

A failed check raises an error and stops the DAG before downstream tasks run, so bad data never reaches the modelled tables.

## Project layout

```text
airflow-pipeline-templates/
├── README.md
└── dags/
    ├── dq_checks.py        # Shared data quality checks
    ├── cdc_dag.py           # Change data capture
    ├── scd_type2_dag.py     # SCD Type 2 history
    ├── delta_load_dag.py    # Delta load
    └── backfill_dag.py      # Backfill with partition guard
```

## Using the templates

Copy `dags/` into your Airflow `dags/` folder (Airflow 2.x, or MWAA on AWS) and set the connections the tasks reference — for example a Postgres/Snowflake connection and an S3 connection. Each DAG's docstring lists the connections and variables it expects. Adjust the schedule, the watermark table and the target tables to your own sources; the load logic stays the same.

## Author

Sony Paras — Senior Data Engineer, Canada (remote). See the [profile README](https://github.com/sonyParas1187/sonyParas1187).

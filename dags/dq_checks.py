"""Shared data quality checks for the pipeline DAGs.

Each check raises ValueError on failure, which fails the Airflow
task and stops downstream tasks — bad data never reaches the
modelled tables. The functions take a DB-API connection and a table
name so the same checks work against Postgres, Snowflake or any
other warehouse. Sample thresholds only; tune them per table.
"""


def check_row_count(conn, table, min_rows=1, max_rows=None):
    """Fail when the table is empty or outside the expected range."""
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        count = cur.fetchone()[0]
    if count < min_rows:
        raise ValueError(f"{table}: only {count} rows, expected at least {min_rows}")
    if max_rows is not None and count > max_rows:
        raise ValueError(f"{table}: {count} rows, expected at most {max_rows}")
    return count


def check_no_nulls(conn, table, columns):
    """Fail when a key column contains nulls."""
    for column in columns:
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {table} WHERE {column} IS NULL")
            nulls = cur.fetchone()[0]
        if nulls:
            raise ValueError(f"{table}.{column}: {nulls} null values")
    return True


def check_unique(conn, table, columns):
    """Fail when business keys are not unique in the target."""
    key = ", ".join(columns)
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT COUNT(*) - COUNT(DISTINCT ({key})) FROM {table}"
        )
        duplicates = cur.fetchone()[0]
    if duplicates:
        raise ValueError(f"{table}: {duplicates} duplicate rows on ({key})")
    return True


def check_freshness(conn, table, timestamp_column, max_lag_minutes=120):
    """Fail when the newest record is older than the expected lag."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT EXTRACT(EPOCH FROM (NOW() - MAX(%s))) / 60 FROM %s"
            % (timestamp_column, table)
        )
        lag_minutes = cur.fetchone()[0]
    if lag_minutes is None or lag_minutes > max_lag_minutes:
        raise ValueError(
            f"{table}: freshest {timestamp_column} is {lag_minutes} minutes old"
        )
    return lag_minutes


def run_all_checks(conn, table, key_columns, timestamp_column):
    """Run every check for a freshly loaded table."""
    count = check_row_count(conn, table)
    check_no_nulls(conn, table, key_columns)
    check_unique(conn, table, key_columns)
    lag = check_freshness(conn, table, timestamp_column)
    print(f"DQ passed for {table}: {count} rows, lag {lag:.1f} minutes")
    return True

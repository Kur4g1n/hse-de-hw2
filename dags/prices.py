import csv
import os
import subprocess
from datetime import date, timedelta
from pathlib import Path

import pendulum
import psycopg2
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1),
    max_active_runs=1,
    params={"batch": Param("first", enum=["first", "second", "late", "bad"])},
    default_args={"retries": 1, "retry_delay": timedelta(seconds=5)},
)
def prices():
    @task
    def extract(params):
        batch = params["batch"]
        with Path(f"/opt/airflow/sample_data/{batch}.csv").open() as file:
            rows = [dict(row, batch=batch) for row in csv.DictReader(file)]
        print(f"{batch}: {len(rows)} events")
        return rows

    @task
    def validate(rows):
        for row in rows:
            if not row["sku"].strip():
                raise AirflowFailException("Missing SKU")
            if not row["price"].isdigit() or int(row["price"]) <= 0:
                raise AirflowFailException(f"Invalid price: {row['price']}")
            day = row["effective_at"]
            if date.fromisoformat(day).isoformat() != day:
                raise AirflowFailException(f"Expected YYYY-MM-DD: {day}")
        print(f"Validated {len(rows)} events")

    @task
    def load_raw(rows):
        with psycopg2.connect(password=os.environ["POSTGRES_PASSWORD"]) as db, db.cursor() as cursor:
            cursor.executemany(
                """insert into raw.prices (batch, sku, price, effective_at)
                   values (%(batch)s, %(sku)s, %(price)s, %(effective_at)s)
                   on conflict (sku, effective_at) do nothing""",
                rows,
            )
            print(f"Inserted {cursor.rowcount} events")

    @task
    def build_ods(params):
        result = subprocess.run(
            ["/home/airflow/dbt/bin/dbt", "build", "--vars", f"batch: {params['batch']}",
             "--target-path", "/tmp/target", "--log-path", "/tmp/logs", "--no-use-colors"],
            cwd="/opt/airflow/dbt",
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        print(result.stdout)
        result.check_returncode()

    rows = extract()
    validate(rows) >> load_raw(rows) >> build_ods()


prices()

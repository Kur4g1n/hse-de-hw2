FROM apache/airflow:2.10.5-python3.11
RUN uv venv /home/airflow/dbt && uv pip install --python /home/airflow/dbt/bin/python dbt-core==1.9.8 dbt-postgres==1.9.1

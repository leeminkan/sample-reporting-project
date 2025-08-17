# airflow/Dockerfile

# Start from the official Airflow image
FROM apache/airflow:2.9.2

# Install the python packages we need for our DAG
RUN pip install --no-cache-dir pandas sqlalchemy psycopg2-binary duckdb
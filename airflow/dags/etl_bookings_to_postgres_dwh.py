# airflow/dags/etl_bookings_to_postgres_dwh.py (renamed for clarity)
from __future__ import annotations

import pandas as pd
import pendulum

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

# We no longer need the duckdb library
# import duckdb


@dag(
    dag_id="etl_bookings_to_postgres_dwh",  # Updated DAG ID
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["reporting", "local_setup"],
)
def etl_pipeline():
    """
    A simple ETL pipeline to demonstrate the architecture.
    """

    @task
    def create_and_load_source_data():
        """
        Simulates creating and loading fresh data into our source 'production' DB.
        In a real scenario, this data would already exist.
        """
        hook = PostgresHook(postgres_conn_id="postgres_source_db")
        conn = hook.get_conn()
        cursor = conn.cursor()

        # Create table if it doesn't exist
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS bookings (
                booking_id SERIAL PRIMARY KEY,
                created_at TIMESTAMP,
                customer_id INT,
                amount NUMERIC(10, 2)
            );
        """
        )

        # Clear old data and insert fresh sample data for the run
        cursor.execute("TRUNCATE TABLE bookings;")
        cursor.execute(
            """
            INSERT INTO bookings (created_at, customer_id, amount) VALUES
            ('2025-08-10 09:15', 101, 50.00),
            ('2025-08-10 10:30', 102, 75.50),
            ('2025-08-11 11:00', 101, 25.00),
            ('2025-08-11 14:00', 103, 120.00),
            ('2025-08-11 15:30', 102, 45.75);
        """
        )
        conn.commit()
        cursor.close()
        conn.close()
        return True

    @task
    def extract_and_transform(success: bool):
        """
        Extracts data from Postgres, transforms it with Pandas.
        """
        if not success:
            return None
        hook = PostgresHook(postgres_conn_id="postgres_source_db")
        df = hook.get_pandas_df(sql="SELECT * FROM bookings;")

        # Simple transformation: aggregate by day
        df["report_date"] = pd.to_datetime(df["created_at"]).dt.date
        daily_summary = (
            df.groupby("report_date")
            .agg(
                total_bookings=("booking_id", "count"), total_revenue=("amount", "sum")
            )
            .reset_index()
        )

        print("--- Transformed Data ---")
        print(daily_summary)

        # Return the transformed data as a dictionary
        return daily_summary.to_dict(orient="records")

    @task
    def load_to_postgres_dwh(data: list[dict]):
        """
        Loads the transformed data into a new table in the same Postgres database.
        This new table is our "data warehouse table".
        """
        if not data:
            return

        hook = PostgresHook(postgres_conn_id="postgres_source_db")
        conn = hook.get_conn()
        cursor = conn.cursor()

        # Create the data warehouse table if it doesn't exist
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS daily_booking_summary (
                report_date DATE,
                total_bookings INT,
                total_revenue NUMERIC(10, 2)
            );
            """
        )

        # Insert the transformed data into the data warehouse table
        for record in data:
            cursor.execute(
                """
                INSERT INTO daily_booking_summary (report_date, total_bookings, total_revenue)
                VALUES (%s, %s, %s);
                """,
                (
                    record["report_date"],
                    record["total_bookings"],
                    record["total_revenue"],
                ),
            )

        conn.commit()
        cursor.close()
        conn.close()

    # Define the task dependencies
    source_data_created = create_and_load_source_data()
    transformed_data = extract_and_transform(source_data_created)
    load_to_postgres_dwh(transformed_data)


etl_pipeline()

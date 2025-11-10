import pendulum
import pandas as pd
from pathlib import Path
from airflow.sdk import dag, task
from sqlalchemy import create_engine, text


def _snowflake_engine():
    """Create a SQLAlchemy engine for Snowflake using hard-coded credentials."""
    account = "account"
    user = "user"
    password = "password"
    database = "SNOWFLAKE_LEARNING_DB"
    schema = "PUBLIC"
    warehouse = "SNOWFLAKE_LEARNING_WH"
    role = "ACCOUNTADMIN"

    url = (
        f"snowflake://{user}:{password}@{account}/{database}/{schema}"
        f"?warehouse={warehouse}&role={role}"
    )
    return create_engine(url)


# Only load the approved Kaggle files referenced in the exercise
OLIST_FILES = [
    "olist_order_reviews_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv",
    "olist_geolocation_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_customers_dataset.csv",
]


@dag(
    dag_id="load_olist_dataset_to_snowflake",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["snowflake", "olist", "etl", "csv", "chunked"],
)
def load_olist_dataset_to_snowflake():
    """Chunked CSV ingestion pipeline that loads Kaggle Olist files into Snowflake."""

    @task
    def load_selected_files():
        base_dir = Path(__file__).resolve().parent
        data_dir = base_dir / "olist"
        engine = _snowflake_engine()

        with engine.begin() as conn:
            conn.exec_driver_sql("USE WAREHOUSE SNOWFLAKE_LEARNING_WH")
            conn.exec_driver_sql("USE DATABASE SNOWFLAKE_LEARNING_DB")
            conn.exec_driver_sql("USE SCHEMA PUBLIC")

            # Create control table if not exists
            conn.exec_driver_sql("""
                CREATE TABLE IF NOT EXISTS LOADED_FILES (
                    FILE_NAME STRING PRIMARY KEY,
                    LOAD_TIMESTAMP TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)

            for file_name in OLIST_FILES:
                csv_path = data_dir / file_name
                if not csv_path.exists():
                    print(f"Skipping missing file: {file_name}")
                    continue

                # Check if already loaded
                result = conn.execute(
                    text("SELECT COUNT(*) FROM LOADED_FILES WHERE FILE_NAME=:file"),
                    {"file": file_name},
                ).scalar()

                if result > 0:
                    print(f"Skipping {file_name}, already loaded.")
                    continue

                table_name = csv_path.stem.lower()
                print(f"Loading {file_name} into {table_name} using chunks...")

                first_chunk = True
                for chunk in pd.read_csv(csv_path, chunksize=50000):
                    chunk.columns = [c.upper() for c in chunk.columns]
                    chunk.to_sql(
                        name=table_name,
                        con=conn,
                        if_exists="replace" if first_chunk else "append",
                        index=False,
                        method="multi",
                    )
                    first_chunk = False

                # Mark as loaded
                conn.execute(
                    text("INSERT INTO LOADED_FILES(FILE_NAME) VALUES(:file)"),
                    {"file": file_name},
                )

    load_selected_files()


# Instantiate DAG
load_olist_dataset_to_snowflake()

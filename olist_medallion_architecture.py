"""
DAG: olist_bronze_to_silver
Full pipeline: S3 bronze -> silver -> Snowflake staging -> dbt gold
v4 — complete end-to-end with intense logging
"""

import sys
import os
import time
import logging
from datetime import datetime, timedelta

# --------------------------------------------------
# Fix Mac proxy/SSL issues for boto3 + snowflake
# --------------------------------------------------
os.environ["AWS_DEFAULT_REGION"]                = "ap-south-1"
os.environ["AWS_METADATA_SERVICE_TIMEOUT"]      = "1"
os.environ["AWS_METADATA_SERVICE_NUM_ATTEMPTS"] = "1"
os.environ["NO_PROXY"]                          = "*"
os.environ["no_proxy"]                          = "*"
os.environ["HTTPS_PROXY"]                       = ""
os.environ["HTTP_PROXY"]                        = ""

PROJECT_PATH     = "/Users/hiveadmin/Documents/etl_project"
DBT_PROJECT_PATH = "/Users/hiveadmin/Documents/etl_project/dbt_olist"

if PROJECT_PATH not in sys.path:
    sys.path.insert(0, PROJECT_PATH)

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

logger = logging.getLogger(__name__)

# --------------------------------------------------
# Config
# --------------------------------------------------
BUCKET       = "lalit-analytics-olist-etl-5c97c252-ddf0-4e44-a787-91c0119ceff7"
BRONZE_PATH  = "bronze/olist/raw/"
SILVER_PATH  = "silver/olist/cleaned/"
TEMP_DIR     = "/tmp/olist_dag"

default_args = {
    "owner": "lalit",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}


def _timer(label: str, start: float) -> float:
    elapsed = round(time.perf_counter() - start, 2)
    logger.info("TIMER | %-44s | %.2fs", label, elapsed)
    return time.perf_counter()


def _section(title: str):
    logger.info("")
    logger.info("  ┌─────────────────────────────────────────┐")
    logger.info("  │  %-40s│", title)
    logger.info("  └─────────────────────────────────────────┘")


def _task_banner(task_name: str, details: dict = None):
    logger.info("=" * 60)
    logger.info("TASK START : %s", task_name)
    logger.info("TIMESTAMP  : %s", datetime.utcnow().isoformat())
    if details:
        for k, v in details.items():
            logger.info("  %-18s: %s", k, v)
    logger.info("=" * 60)


def _task_complete(task_name: str, dag_start: float, summary: dict = None):
    total = round(time.perf_counter() - dag_start, 2)
    logger.info("")
    logger.info("=" * 60)
    logger.info("TASK COMPLETE : %s", task_name)
    logger.info("TOTAL TIME    : %.2fs", total)
    if summary:
        logger.info("SUMMARY:")
        for k, v in summary.items():
            logger.info("  %-18s: %s", k, v)
    logger.info("=" * 60)
    return total


# ==================================================
# DAG
# ==================================================
@dag(
    dag_id="olist_medallion_architecture",
    description="OLIST full ETL: S3 bronze -> silver -> Snowflake -> dbt gold",
    start_date=datetime(2026, 3, 19),
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    tags=["olist", "etl", "bronze-silver", "snowflake", "dbt"],
)
def olist_bronze_to_silver_dag():

    # ------------------------------------------------
    # TASK 1 — Ingest from S3 bronze
    # ------------------------------------------------
    @task
    def task_ingest():
        dag_start = time.perf_counter()
        _task_banner("task_ingest", {
            "bucket":      BUCKET,
            "bronze_path": BRONZE_PATH,
            "temp_dir":    TEMP_DIR,
            "project_path_in_sys": PROJECT_PATH in sys.path,
        })

        _section("1/4  Imports")
        t = time.perf_counter()
        from custom_data_loader import DataProcessor
        from custom_utils import dfs_to_folder
        t = _timer("custom modules imported", t)

        import boto3
        t = _timer("boto3 imported", t)

        _section("2/4  S3 discovery")
        t = time.perf_counter()
        s3 = boto3.client("s3")
        t = _timer("boto3.client('s3') initialised", t)

        t = time.perf_counter()
        response = s3.list_objects_v2(Bucket=BUCKET, Prefix=BRONZE_PATH)
        csv_files = [
            o["Key"] for o in response.get("Contents", [])
            if o["Key"].endswith(".csv")
        ]
        logger.info("Found %d CSV files in s3://%s/%s", len(csv_files), BUCKET, BRONZE_PATH)
        for f in csv_files:
            logger.info("  -> %s", f)
        t = _timer("list_objects_v2 complete", t)

        if not csv_files:
            raise ValueError(f"No CSV files found at s3://{BUCKET}/{BRONZE_PATH}")

        _section("3/4  S3 read")
        t = time.perf_counter()
        loader = DataProcessor(BUCKET)
        dfs = loader.s3_to_df(path=BRONZE_PATH)
        t = _timer("s3_to_df complete (all files)", t)

        total_rows = sum(df.shape[0] for df in dfs.values())
        total_cols = sum(df.shape[1] for df in dfs.values())
        logger.info("Loaded %d tables | total rows=%d | total cols=%d", len(dfs), total_rows, total_cols)
        logger.info("Per-table breakdown:")
        for name, df in dfs.items():
            logger.info("  %-44s | rows=%-8d | cols=%d", name, df.shape[0], df.shape[1])

        if not dfs:
            raise ValueError("DataProcessor returned empty dict — S3 read failed")

        _section("4/4  Save to /tmp")
        t = time.perf_counter()
        raw_temp = os.path.join(TEMP_DIR, "raw")
        os.makedirs(raw_temp, exist_ok=True)
        logger.info("Saving %d tables to %s", len(dfs), raw_temp)
        dfs_to_folder(dfs, raw_temp)
        t = _timer("dfs_to_folder complete", t)

        _task_complete("task_ingest", dag_start, {
            "tables_loaded": len(dfs),
            "total_rows":    total_rows,
            "temp_path":     raw_temp,
        })
        return list(dfs.keys())

    # ------------------------------------------------
    # TASK 2 — Clean
    # ------------------------------------------------
    @task
    def task_clean(table_names: list):
        dag_start = time.perf_counter()
        _task_banner("task_clean", {
            "tables": table_names,
            "temp_raw":    os.path.join(TEMP_DIR, "raw"),
            "temp_silver": os.path.join(TEMP_DIR, "silver"),
        })

        _section("1/5  Imports")
        t = time.perf_counter()
        import pandas as pd
        from custom_utils import remove_duplicates_and_log, dfs_to_folder
        from custom_bronze_functions import (
            convert_datetime_columns,
            mandatory_computed_columns,
            mandatory_rename_columns_in_products_table,
            fill_nulls_with_median,
            clean_descriptive_nulls,
            flag_order_inconsistencies,
        )
        t = _timer("all imports complete", t)

        _section("2/5  Load from /tmp/raw")
        t = time.perf_counter()
        raw_temp = os.path.join(TEMP_DIR, "raw")
        dfs = {}
        for name in table_names:
            path = os.path.join(raw_temp, f"{name}.csv")
            dfs[name] = pd.read_csv(path)
            logger.info("  Loaded %-40s | rows=%d", name, len(dfs[name]))
        t = _timer("load all CSVs from /tmp/raw", t)

        _section("3/5  Core cleaning")
        t = time.perf_counter()
        dfs = remove_duplicates_and_log(dfs, num_of_last_columns_to_ignore=5)
        t = _timer("remove_duplicates_and_log", t)

        t = time.perf_counter()
        dfs = convert_datetime_columns(dfs)
        t = _timer("convert_datetime_columns", t)

        t = time.perf_counter()
        dfs = mandatory_computed_columns(dfs)
        t = _timer("mandatory_computed_columns", t)

        _section("4/5  Table-specific cleaning")
        if "products" in dfs:
            t = time.perf_counter()
            before = dfs["products"].shape
            dfs["products"] = mandatory_rename_columns_in_products_table(dfs["products"])
            t = _timer("products: rename cols", t)

            t = time.perf_counter()
            dfs["products"] = fill_nulls_with_median(
                dfs["products"],
                numeric_columns=[
                    "product_weight_g", "product_length_cm",
                    "product_height_cm", "product_width_cm",
                ],
                group_by_column="product_category_name",
            )
            t = _timer("products: fill_nulls_with_median", t)

            t = time.perf_counter()
            dfs["products"] = clean_descriptive_nulls(
                dfs["products"],
                category_columns=["product_category_name"],
                descriptive_numeric_columns=[
                    "product_name_length",
                    "product_description_length",
                    "product_photos_qty",
                ],
            )
            after = dfs["products"].shape
            t = _timer("products: clean_descriptive_nulls", t)
            logger.info("  products shape: %s -> %s", before, after)
        else:
            logger.warning("  'products' table not found in dfs — skipping product cleaning")

        if "orders" in dfs:
            t = time.perf_counter()
            before_flags = dfs["orders"].shape[1]
            dfs["orders"] = flag_order_inconsistencies(dfs["orders"])
            after_flags = dfs["orders"].shape[1]
            t = _timer("orders: flag_order_inconsistencies", t)
            logger.info("  orders: cols before=%d after=%d (flags added)", before_flags, after_flags)
            conflict_count = dfs["orders"]["has_status_delivery_conflict"].sum()
            missing_approval = dfs["orders"]["has_missing_approval_timestamp"].sum()
            logger.info("  orders: has_status_delivery_conflict=%d", conflict_count)
            logger.info("  orders: has_missing_approval_timestamp=%d", missing_approval)
        else:
            logger.warning("  'orders' table not found in dfs — skipping order flag step")

        _section("5/5  Save silver to /tmp")
        logger.info("Row counts after all cleaning:")
        total_rows = 0
        for name, df in dfs.items():
            logger.info("  %-44s | rows=%-8d | cols=%d", name, df.shape[0], df.shape[1])
            total_rows += df.shape[0]

        t = time.perf_counter()
        silver_temp = os.path.join(TEMP_DIR, "silver")
        os.makedirs(silver_temp, exist_ok=True)
        dfs_to_folder(dfs, silver_temp)
        t = _timer("save silver to /tmp/silver", t)

        _task_complete("task_clean", dag_start, {
            "tables_cleaned": len(dfs),
            "total_rows_out": total_rows,
            "silver_temp":    silver_temp,
        })
        return list(dfs.keys())

    # ------------------------------------------------
    # TASK 3 — Upload to S3 silver
    # ------------------------------------------------
    @task
    def task_upload_silver(table_names: list):
        dag_start = time.perf_counter()
        _task_banner("task_upload_silver", {
            "tables":      table_names,
            "s3_target":   f"s3://{BUCKET}/{SILVER_PATH}",
            "table_count": len(table_names),
        })

        import pandas as pd
        from custom_data_loader import DataProcessor

        silver_temp = os.path.join(TEMP_DIR, "silver")
        loader = DataProcessor(BUCKET)

        total_rows_uploaded = 0
        for name in table_names:
            t = time.perf_counter()
            df = pd.read_csv(os.path.join(silver_temp, f"{name}.csv"))
            rows, cols = df.shape
            logger.info("  Uploading %-40s | rows=%-8d | cols=%d", name, rows, cols)
            loader.dfs_to_s3_folder(dfs={name: df}, folder_path=SILVER_PATH)
            total_rows_uploaded += rows
            _timer(f"S3 upload: {name}", t)

        _task_complete("task_upload_silver", dag_start, {
            "tables_uploaded":    len(table_names),
            "total_rows_uploaded": total_rows_uploaded,
            "s3_path":            f"s3://{BUCKET}/{SILVER_PATH}",
        })
        return table_names

    # ------------------------------------------------
    # TASK 4 — Metadata
    # ------------------------------------------------
    @task
    def task_metadata(table_names: list):
        dag_start = time.perf_counter()
        _task_banner("task_metadata", {
            "reading_from": f"s3://{BUCKET}/{SILVER_PATH}",
            "writing_to":   f"s3://{BUCKET}/silver/olist/",
        })

        t = time.perf_counter()
        from custom_data_loader import DataProcessor
        t = _timer("imports", t)

        t = time.perf_counter()
        loader = DataProcessor(BUCKET)
        loader.generate_metadata_for_folder(
            path_to_read=SILVER_PATH,
            path_to_write="silver/olist/",
        )
        t = _timer("generate_metadata_for_folder", t)

        _task_complete("task_metadata", dag_start, {
            "metadata_written_for": len(table_names),
        })

    # ------------------------------------------------
    # TASK 5 — Load silver into Snowflake staging
    # ------------------------------------------------
    @task
    def task_load_staging(table_names: list):
        dag_start = time.perf_counter()
        _task_banner("task_load_staging", {
            "tables":        table_names,
            "target_db":     "OLIST",
            "target_schema": "STAGING",
            "warehouse":     "OLIST_WH",
            "role":          "TRANSFORM",
            "strategy":      "write_pandas (overwrite)",
        })

        _section("1/3  Imports + Snowflake connection")
        t = time.perf_counter()
        import pandas as pd
        import snowflake.connector
        from snowflake.connector.pandas_tools import write_pandas
        t = _timer("imports complete", t)

        t = time.perf_counter()
        conn_sf = snowflake.connector.connect(
            account="ERPUSBX-FH85136",
            user="DBT_USER",
            password="dbtPassword123",   # password (don't commit)
            warehouse="OLIST_WH",
            database="OLIST",
            schema="STAGING",
            role="TRANSFORM",
        )
        t = _timer("snowflake.connector.connect()", t)

        # Quick connection test
        t = time.perf_counter()
        cur = conn_sf.cursor()
        version = cur.execute("SELECT CURRENT_VERSION()").fetchone()
        logger.info("Snowflake connection verified | version=%s", version[0])
        cur.close()
        t = _timer("connection test", t)

        _section("2/3  Load tables via write_pandas")
        silver_temp = os.path.join(TEMP_DIR, "silver")
        total_rows_loaded = 0

        for name in table_names:
            t = time.perf_counter()

            # Read from /tmp/silver
            df = pd.read_csv(os.path.join(silver_temp, f"{name}.csv"))
            rows, cols = df.shape
            logger.info("  Loading %-40s | rows=%-8d | cols=%d", name, rows, cols)

            # Snowflake requires uppercase column names
            df.columns = [c.upper() for c in df.columns]
            logger.info("  Columns: %s", list(df.columns))

            # write_pandas is Snowflake's official pandas integration
            # uses internal staging + COPY INTO under the hood — much faster than to_sql
            success, nchunks, nrows, output = write_pandas(
                conn=conn_sf,
                df=df,
                table_name=name.upper(),
                schema="STAGING",
                database="OLIST",
                auto_create_table=True,   # creates table if it doesn't exist
                overwrite=True,           # drops and recreates = full load
            )
            elapsed = round(time.perf_counter() - t, 2)
            total_rows_loaded += rows

            if success:
                logger.info(
                    "  DONE %-40s | success=True | chunks=%-3d | rows=%-8d | %.2fs",
                    name, nchunks, nrows, elapsed
                )
            else:
                logger.error("  FAILED to load %s — output: %s", name, output)
                raise RuntimeError(f"write_pandas failed for table: {name}")

        _section("3/3  Verify row counts in Snowflake")
        cur = conn_sf.cursor()
        for name in table_names:
            result = cur.execute(
                f'SELECT COUNT(*) FROM OLIST.STAGING."{name.upper()}"'
            ).fetchone()
            logger.info(
                "  SNOWFLAKE COUNT %-34s | rows=%d",
                name.upper(), result[0]
            )
        cur.close()

        # Close connection cleanly
        conn_sf.close()
        logger.info("Snowflake connection closed")

        _task_complete("task_load_staging", dag_start, {
            "tables_loaded":    len(table_names),
            "total_rows":       total_rows_loaded,
            "snowflake_schema": "OLIST.STAGING",
            "method":           "write_pandas (COPY INTO)",
        })
        return table_names

    # ------------------------------------------------
    # TASK 6 — dbt run (BashOperator)
    # ------------------------------------------------
    dbt_run = BashOperator(
        task_id="task_dbt_run",
        bash_command=(
            f"echo '--- dbt run starting ---' && "
            f"echo 'DBT project: {DBT_PROJECT_PATH}' && "
            f"echo 'Timestamp: '$(date -u) && "
            f"cd {DBT_PROJECT_PATH} && "
            f"export no_proxy='*' && "
            f"export NO_PROXY='*' && "
            f"export HTTPS_PROXY='' && "
            f"export HTTP_PROXY='' && "
            f"echo '--- Running dbt run ---' && "
            f"/Users/hiveadmin/Documents/etl_project/etl_env/bin/dbt run "
            f"--profiles-dir /Users/hiveadmin/.dbt && "
            f"echo '--- dbt run finished successfully ---'"
        ),
        env={
            **os.environ,
            "no_proxy":    "*",
            "NO_PROXY":    "*",
            "HTTPS_PROXY": "",
            "HTTP_PROXY":  "",
        },
    )

    # ------------------------------------------------
    # TASK 7 — dbt test (BashOperator)
    # ------------------------------------------------
    dbt_test = BashOperator(
        task_id="task_dbt_test",
        bash_command=(
            f"echo '--- dbt test starting ---' && "
            f"echo 'Timestamp: '$(date -u) && "
            f"cd {DBT_PROJECT_PATH} && "
            f"export no_proxy='*' && "
            f"export NO_PROXY='*' && "
            f"export HTTPS_PROXY='' && "
            f"export HTTP_PROXY='' && "
            f"echo '--- Running dbt test ---' && "
            f"/Users/hiveadmin/Documents/etl_project/etl_env/bin/dbt test "
            f"--profiles-dir /Users/hiveadmin/.dbt && "
            f"echo '--- dbt test finished: all tests passed ---'"
        ),
        env={
            **os.environ,
            "no_proxy":    "*",
            "NO_PROXY":    "*",
            "HTTPS_PROXY": "",
            "HTTP_PROXY":  "",
        },
    )

    # ------------------------------------------------
    # Wire up all 7 tasks
    # ------------------------------------------------
    tables   = task_ingest()
    cleaned  = task_clean(tables)
    uploaded = task_upload_silver(cleaned)
    meta     = task_metadata(uploaded)
    staged   = task_load_staging(uploaded)

    # dbt waits for BOTH metadata and staging to finish
    [meta, staged] >> dbt_run >> dbt_test


olist_bronze_to_silver_dag()
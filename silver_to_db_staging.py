"""
This file pulls data from the silver_layer,
collects them as dataframes and upload them to Postgre DB
"""

from dotenv import load_dotenv
import os
import pandas as pd
import logging
import sys
import time
import datetime
from custom_data_loader import DataProcessor            # For loading data to dataframes
from custom_utils import (print_df, print_dfs_head, print_summary, generate_and_upload_metadata, dfs_to_folder, remove_duplicates_and_log, check_nulls_in_dfs, log_summary_table_debug, log_summary_info)

# --------------------------------------------------
# Logging Configuration
# --------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    handlers=[
        logging.FileHandler("bronze_to_silver.log"),
        logging.StreamHandler(sys.stdout),
    ],
)

logger = logging.getLogger(__name__)

# --------------------------------------------------
# Getting Configurations
# --------------------------------------------------

load_dotenv()
supabase_conn = os.getenv("SUPABASE_CONN")
silver_folder_path = os.getenv("SILVER_FOLDER")
bucket = os.getenv('S3_BUCKET')



def main():
    try:
        start_wall_time = datetime.datetime.now(datetime.timezone.utc)
        start_perf = time.perf_counter()
        logger.info("Script started at %s", start_wall_time.isoformat())
        logger.info("🚀 Starting Silver → Staging ETL pipeline")

        # --------------------------------------------------
        # Loading the dataframes from S3 Silver
        # --------------------------------------------------
        logger.info("Loading tables from S3 SILVER = %s",silver_folder_path)
        data_loader = DataProcessor(bucket)
        silver_dfs = data_loader.s3_to_df(path=silver_folder_path)
        logger.info("All tables loaded successfully to silver_dfs dict")    

        # --------------------------------------------------
        # Logging table's summary
        # --------------------------------------------------
        log_summary_info(silver_dfs,include_null_percentage=False)
        logger.debug("Below is the dubug level logging")
        log_summary_table_debug(silver_dfs,include_null_percentage=False)
        logger.info('All tables are summarized in the logs successfully')

        # --------------------------------------------------
        # Exporting tables to SUPABASE
        # --------------------------------------------------
        data_loader.silver_dfs_to_supabase(dfs = silver_dfs, connection_string = supabase_conn)
            
    except Exception:
        logger.exception("❌ Pipeline failed with an unexpected error")
        raise

    finally:
        end_wall_time = datetime.datetime.now(datetime.timezone.utc)
        end_perf = time.perf_counter()
        duration_seconds = round(end_perf - start_perf, 2)

        logger.info("Script finished at %s", end_wall_time.isoformat())
        logger.info("Total execution time: %.2f seconds", duration_seconds)

if __name__ == '__main__':
    main()




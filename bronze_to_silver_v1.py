"""
Bronze → Silver ETL Pipeline
Extract data from S3, clean it, enrich it, and upload to Silver layer.
"""

import logging
import sys
import datetime
import time
from custom_data_loader import DataProcessor
from custom_utils import (
    print_df,
    print_dfs_head,
    print_summary,
    generate_and_upload_metadata,
    dfs_to_folder,
    remove_duplicates_and_log,
    check_nulls_in_dfs,
)
from custom_bronze_functions import (
    convert_datetime_columns,
    mandatory_computed_columns,
    mandatory_rename_columns_in_products_table,
    fill_nulls_with_median,
    clean_descriptive_nulls,
    flag_order_inconsistencies,
)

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
# Configuration
# --------------------------------------------------

bucket = "lalit-analytics-olist-etl-5c97c252-ddf0-4e44-a787-91c0119ceff7"

files = [
    "orders.csv",
    "order_items.csv",
    "customers.csv",
    "products.csv",
    "sellers.csv",
    "order_payments.csv",
    "order_reviews.csv",
    "geolocation.csv",
    "product_category_name_translation.csv",
]


def main():
    try:
        start_wall_time = datetime.datetime.now(datetime.timezone.utc)
        start_perf = time.perf_counter()
        logger.info("Script started at %s", start_wall_time.isoformat())
        logger.info("🚀 Starting Bronze → Silver ETL pipeline")

        # --------------------------------------------------
        # Load Raw Data
        # --------------------------------------------------
        logger.info("Reading raw data from S3")
        loader = DataProcessor(bucket)
        raw_dfs = loader.s3_to_df()

        logger.info("Successfully loaded %d tables", len(raw_dfs))

        # Optional summary
        logger.info("Generating initial data summary")
        print_summary(raw_dfs, include_null_percentage=False)

        # --------------------------------------------------
        # Save Raw Snapshot
        # --------------------------------------------------
        logger.info("Saving raw data snapshot locally")
        dfs_to_folder(raw_dfs, "raw_data")

        # --------------------------------------------------
        # Metadata Generation
        # --------------------------------------------------
        logger.info("Generating metadata for bronze layer")
        loader.generate_metadata_for_folder(
            path_to_read="bronze/olist/raw/",
            path_to_write="bronze/olist/",
        )

        # --------------------------------------------------
        # Remove Duplicates
        # --------------------------------------------------
        logger.info("Removing duplicates")
        cleaned_dfs = remove_duplicates_and_log(
            raw_dfs, num_of_last_columns_to_ignore=5
        )

        # --------------------------------------------------
        # Datetime Formatting
        # --------------------------------------------------
        logger.info("Converting datetime columns")
        cleaned_dfs = convert_datetime_columns(cleaned_dfs)

        # --------------------------------------------------
        # Add Mandatory Columns
        # --------------------------------------------------
        logger.info("Adding computed columns")
        cleaned_dfs = mandatory_computed_columns(cleaned_dfs)

        # --------------------------------------------------
        # Null Investigation (Products)
        # --------------------------------------------------
        logger.info("Investigating product nulls")

        problematic_products = (
            cleaned_dfs["products"][
                cleaned_dfs["products"]["product_weight_g"].isnull()
            ]
            .merge(cleaned_dfs["order_items"], on="product_id", how="inner")
            .merge(cleaned_dfs["orders"], on="order_id", how="inner")
        )

        logger.info(
            "Found %d problematic product rows, problematic_products_type = %s",
            len(problematic_products), type(problematic_products),
        )

        # --------------------------------------------------
        # Products Cleaning
        # --------------------------------------------------

        logger.info("Renaming product columns")
        cleaned_dfs["products"] = mandatory_rename_columns_in_products_table(
            cleaned_dfs["products"]
        )
            # 
        logger.info("Filling numeric nulls with median")
        numeric_columns = [
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ]
            # 
        cleaned_dfs["products"] = fill_nulls_with_median(
            cleaned_dfs["products"],
            numeric_columns,
            group_by_column="product_category_name",
        )
            # 
        logger.info("Cleaning descriptive null columns")
        cleaned_dfs["products"] = clean_descriptive_nulls(
            cleaned_dfs["products"],
            category_columns=["product_category_name"],
            descriptive_numeric_columns=[
                "product_name_length",
                "product_description_length",
                "product_photos_qty",
            ],
        )

        # --------------------------------------------------
        # Orders Table Fixes
        # --------------------------------------------------
        logger.info("Flagging order inconsistencies")
        cleaned_dfs["orders"] = flag_order_inconsistencies(
            cleaned_dfs["orders"]
        )

        logger.info("Generating final cleaned summary")
        print_summary(cleaned_dfs)

        # --------------------------------------------------
        # Upload to Silver
        # --------------------------------------------------
        logger.info("Uploading cleaned data to Silver layer")
        silver_folder = "silver/olist/cleaned/"

        loader.dfs_to_s3_folder(
            dfs=cleaned_dfs,
            folder_path=silver_folder,
        )

        logger.info("Generating metadata for Silver layer")
        loader.generate_metadata_for_folder(
            "silver/olist/cleaned/",
            "silver/olist/",
        )
        logger.info("✅ Cleaned tables uploaded to S3 successfully")

        # --------------------------------------------------
        # Upload to Silver Folder
        # --------------------------------------------------
        logger.info("Uploading cleaned data to Local Silver folder")
        local_silver_folder = 'silver_layer_files'
        dfs_to_folder(cleaned_dfs, local_silver_folder)
        
        logger.info("✅ ETL Pipeline completed successfully")

    except Exception:
        logger.exception("❌ Pipeline failed with an unexpected error")
        raise
    finally:
        end_wall_time = datetime.datetime.now(datetime.timezone.utc)
        end_perf = time.perf_counter()
        duration_seconds = round(end_perf - start_perf, 2)

        logger.info("Script finished at %s", end_wall_time.isoformat())
        logger.info("Total execution time: %.2f seconds", duration_seconds)


if __name__ == "__main__":
    main()
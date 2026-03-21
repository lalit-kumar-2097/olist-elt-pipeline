import boto3
import pandas as pd
from tabulate import tabulate
from custom_utils import summary_for_dfs, print_df, print_summary
import json
import datetime
from io import StringIO
import logging

# For the last function
from sqlalchemy import create_engine
import os

# from custom_data_loader import DataProcessor

logger = logging.getLogger(__name__)

class DataProcessor:
    """
    This class is responsible for processing data from S3. 
    It includes methods to read CSV files from S3, perform basic cleaning, and provide summaries of the dataframes.
    Attributes:
        bucket (str): The name of the S3 bucket to read from.
        s3 (boto3.client): The S3 client used to interact with the S3 service.
    Methods:
        s3_to_df(files, path): Reads specified CSV files from S3, performs basic cleaning, and returns a dictionary of dataframes.
    """
    def __init__(self, bucket):
        self.bucket = bucket
        self.s3 = boto3.client("s3")


    def s3_to_df(self, path: str = "bronze/olist/raw/") -> dict[str, pd.DataFrame]:
        dfs = {}

        logger.info("Starting S3 ingestion from bucket='%s', prefix='%s'", self.bucket, path)

        try:
            response = self.s3.list_objects_v2(
                Bucket=self.bucket,
                Prefix=path
            )
        except Exception:
            logger.exception("Failed to list objects in bucket='%s', prefix='%s'", self.bucket, path)
            return dfs

        if "Contents" not in response:
            logger.warning("No objects found in bucket='%s', prefix='%s'", self.bucket, path)
            return dfs

        # Filter only .csv files
        csv_keys = [
            obj["Key"]
            for obj in response["Contents"]
            if obj["Key"].endswith(".csv")
        ]

        if not csv_keys:
            logger.warning("No CSV files found in bucket='%s', prefix='%s'", self.bucket, path)
            return dfs

        logger.info("Found %d CSV file(s) in prefix='%s'", len(csv_keys), path)

        zip_dtypes = {
            'customer_zip_code_prefix': str,
            'geolocation_zip_code_prefix': str,
            'seller_zip_code_prefix': str,
            'geolocation_lat': float,
            'geolocation_lat': float
        }
        for key in csv_keys:
            file = key.split("/")[-1]
            logger.debug("Processing file='%s'", key)

            try:
                obj = self.s3.get_object(
                    Bucket=self.bucket,
                    Key=key
                )
                df = pd.read_csv(obj["Body"],dtype = zip_dtypes)
            except Exception:
                logger.exception("Failed to read file='%s' from bucket='%s'", key, self.bucket)
                continue

            now = datetime.datetime.now(datetime.timezone.utc)

            # Metadata columns
            df["_ingested_at"] = now
            df["_source_file"] = file
            df["_source_path"] = key
            df["_source_bucket"] = self.bucket
            df["_ingestion_id"] = f"{file}_{now.isoformat()}"

            # Strip spaces in string columns
            for col in df.select_dtypes(include="object"):
                df[col] = df[col].str.strip()

            dfs[file.replace(".csv", "")] = df

        logger.info(
            "Completed S3 ingestion. Successfully loaded %d dataset(s) from prefix='%s'",
            len(dfs),
            path,
        )

        return dfs


    def generate_metadata_for_folder(self, path_to_read: str, path_to_write: str) -> None:
        """
        Generates metadata for all CSV files in a given S3 folder
        and uploads metadata JSON files to another folder.

        Args:
            path_to_read (str): S3 folder path containing CSV files
            path_to_write (str): S3 folder path where metadata should be saved
        """

        if not path_to_read.endswith("/"):
            path_to_read += "/"

        if not path_to_write.endswith("/"):
            path_to_write += "/"

        try:
            response = self.s3.list_objects_v2(
                Bucket=self.bucket,
                Prefix=path_to_read
            )

            if "Contents" not in response:
                print("No files found.")
                return

            for obj in response["Contents"]:
                key = obj["Key"]

                # Only process CSV files
                if not key.endswith(".csv"):
                    continue

                file_name = key.split("/")[-1]
                print(f"Generating metadata for {file_name}")

                file_obj = self.s3.get_object(
                    Bucket=self.bucket,
                    Key=key
                )

                df = pd.read_csv(file_obj["Body"])

                metadata = {
                    "file_name": file_name,
                    "row_count": int(df.shape[0]),
                    "column_count": int(df.shape[1]),
                    "null_count": int(df.isnull().sum().sum()),
                    "duplicate_count": int(df.duplicated().sum()),
                    "metadata_prepared_at": datetime.datetime.utcnow().isoformat(),
                    "source_path": key,
                    "source_bucket": self.bucket,
                    "column_types": {col: str(dtype) for col, dtype in df.dtypes.items()},
                    "null_counts_per_column": {
                        col: int(df[col].isnull().sum()) for col in df.columns
                    }
                }

                metadata_key = f"{path_to_write}metadata/{file_name.replace('.csv','')}_metadata.json"

                self.s3.put_object(
                    Bucket=self.bucket,
                    Key=metadata_key,
                    Body=json.dumps(metadata, indent=4),
                    ContentType="application/json"
                )

                print(f"Metadata uploaded for {file_name}")

        except Exception as e:
            print(f"Error processing folder: {e}")
    

    def dfs_to_s3_folder(self, dfs: dict[str, pd.DataFrame], folder_path: str) -> None:
        """
        Uploads dictionary of DataFrames to a specified folder in S3.
        The bucket is alredy loaded
        Args:
            dfs (dict[str, pd.DataFrame]): Dictionary of dataframes
            folder_path (str): S3 folder path (e.g., 'silver/olist/cleaned/')
        """

        # Ensure folder path ends with "/"
        if not folder_path.endswith("/"):
            folder_path += "/"

        # Logging
        logger.info("Starting upload of %d tables to %s", len(dfs), folder_path)

        for table_name, df in dfs.items():
            try:
                # print(f"Uploading {table_name} to {folder_path}")
                logger.info(
                    "Uploading %s (%d rows, %d columns) to %s",
                    table_name,
                    df.shape[0],
                    df.shape[1],
                    folder_path
                )

                csv_buffer = StringIO()
                df.to_csv(csv_buffer, index=False)

                s3_key = f"{folder_path}{table_name}.csv"

                self.s3.put_object(
                    Bucket=self.bucket,
                    Key=s3_key,
                    Body=csv_buffer.getvalue(),
                    ContentType="text/csv"
                )

                logger.info("%s uploaded successfully", table_name)

            except Exception as e:
                # print(f"Error uploading {table_name}: {e}")
                logger.exception("Error uploading %s", table_name)

    def silver_dfs_to_supabase(self, dfs: dict[str, pd.DataFrame], connection_string: str):
        logger.info('Creating engine and configs')        
        engine = create_engine(connection_string)
        logger.info('Engine and configs established successfully')
        with engine.begin() as conn:
            for table_name, df in dfs.items():
                logger.info('Loading %s to staging schema...',table_name)

                df.to_sql(
                    name=table_name,
                    con=conn,
                    schema="staging",
                    if_exists="replace",  # for now 
                    index=False,
                    method="multi"
                )        
        logger.info("All tables loaded successfully.")


# --------------------------------------------------
# Older version of s3_to_df
# --------------------------------------------------

# def s3_to_df(self, files, path="bronze/olist/raw/"):
    # def s3_to_df(self, files: list[str], path: str = "bronze/olist/raw/") -> dict[str, pd.DataFrame]:
    #     dfs = {}
    #     for file in files:
    #         print(f"Processing {file}")
    #         try:
    #             obj = self.s3.get_object(
    #                 Bucket=self.bucket,
    #                 Key=f"{path}{file}"
    #             )
    #             df = pd.read_csv(obj["Body"])
    #         except Exception as e:
    #             print(f"Error reading {file}: {e}")
    #             continue
    #         # Adding metadata columns for tracking
    #         df["_ingested_at"] = datetime.datetime.now(datetime.timezone.utc)
    #         df["_source_file"] = file
    #         df["_source_path"] = f"{path}{file}"
    #         df["_source_bucket"] = self.bucket
    #         df["_ingestion_id"] = f"{file}_{datetime.datetime.now(datetime.timezone.utc).isoformat()}"
    #         # Strip spaces in string columns to remove trailing spaces
    #         for col in df.select_dtypes(include="object"):
    #             df[col] = df[col].str.strip()
    #         dfs[file.replace(".csv", "")] = df
    #     return dfs
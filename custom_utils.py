'''
This module contains utility functions for printing dataframes in a tabulated format.
It also includes a function to generate metadata for a given file and upload it to S3.
A function to save dataframes to a specified folder path.
Custom function to delete duplicates from dataframes and log the number of duplicates removed.
'''

from os import path
import boto3
import datetime
import json
import pandas as pd
from tabulate import tabulate
from custom_analyzer import summary_for_dfs
import logging

# from custom_utils import print_df, print_dfs_head, print_summary, generate_and_upload_metadata, dfs_to_folder, remove_duplicates_and_log, check_nulls_in_dfs, log_summary_info, log_summary_table_debug

logger = logging.getLogger(__name__)

def print_df(df: pd.DataFrame, rows: int = 5) -> None:
    print(tabulate(df.head(rows), headers='keys', tablefmt='psql', showindex=False))

def print_dfs_head(dfs):
    for file, df in dfs.items():
        print(f"Dataframe: {file}")
        print(tabulate(df.head(5), headers='keys', tablefmt='psql', showindex=False))
        print("\n" * 2)

def print_summary(dfs: dict[str, pd.DataFrame], include_null_percentage: bool = True) -> None:
    print(tabulate(summary_for_dfs(dfs, include_null_percentage), headers='keys', tablefmt='psql', showindex=False))

def log_summary_table_debug(dfs: dict[str, pd.DataFrame], include_null_percentage: bool = True) -> None:
    summary_df = summary_for_dfs(dfs, include_null_percentage)

    if summary_df.empty:
        logger.info("Summary table is empty.")
        return

    logger.debug(
        "Dataset Summary:\n%s",
        tabulate(summary_df, headers="keys", tablefmt="psql", showindex=False)
    )

def log_summary_info(dfs: dict[str, pd.DataFrame], include_null_percentage: bool = True) -> None:
    if not dfs:
        logger.info("No datasets available for summary logging.")
        return

    logger.info("Logging summary for %d dataset(s)", len(dfs))

    for table, df in dfs.items():
        no_datetime_cols = df.select_dtypes(
            include=["datetime", "datetime64", "datetime64[us, UTC]"]
        ).shape[1]

        total_nulls = df.isnull().sum().sum()
        total_duplicates = df.duplicated().sum()

        if include_null_percentage:
            null_pct = round((df.isnull().mean().mean()) * 100, 2)
            logger.info(
                "Table='%s' | rows=%d | cols=%d | nulls=%d | duplicates=%d | datetime_cols=%d | avg_null_pct=%.2f%%",
                table,
                df.shape[0],
                df.shape[1],
                total_nulls,
                total_duplicates,
                no_datetime_cols,
                null_pct,
            )
        else:
            logger.info(
                "Table='%s' | rows=%d | cols=%d | nulls=%d | duplicates=%d | datetime_cols=%d",
                table,
                df.shape[0],
                df.shape[1],
                total_nulls,
                total_duplicates,
                no_datetime_cols,
            )

def generate_and_upload_metadata(bucket: str, path_to_read: str, path_to_write: str, file: str) -> None:
    """
    Generates metadata for a given file and uploads it to S3.
    Args:
        bucket (str): The name of the S3 bucket to fetch the data from and upload to.
        path_to_read (str): The path in the S3 bucket where the file is stored.
        path_to_write (str): The path in the S3 bucket where the metadata should be written.
        file (str): The name of the file for which metadata is being generated.
    """
    s3 = boto3.client("s3")

    try:
        obj = s3.get_object(
            Bucket=bucket,
            Key=f"{path_to_read}{file}"
        )
        df = pd.read_csv(obj["Body"])
    except Exception as e:
        print(f"Error reading {file}: {e}")

    metadata = {
        "file_name": file,
        "row_count": int(df.shape[0]),
        "column_count": int(df.shape[1]),
        "null_count": int(df.isnull().sum().sum()),
        "duplicate_count": int(df.duplicated().sum()),
        "metadata_prepared_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "source_path": f"{path_to_read}{file}",
        "source_bucket": bucket,
        "column_type": {col: str(dtype) for col, dtype in df.dtypes.items()},
        "null_counts_per_column": {col: int(df[col].isnull().sum()) for col in df.columns},
        "duplicate_count_per_column": {col: int(df.duplicated(subset=[col]).sum()) for col in df.columns}
    }
    # Upload metadata to S3
    try:
        s3.put_object(
            Bucket=bucket,
            Key=f"{path_to_write}metadata/{file}_metadata.json",
            Body=json.dumps(metadata)
        )
        print(f"Metadata for {file} uploaded successfully.")
    except Exception as e:
        print(f"Error uploading metadata for {file}: {e}")
    return None

def dfs_to_folder(dfs: dict[str, pd.DataFrame], folder_path: str) -> None:
    """Saves each dataframe in the dictionary to a CSV file in the specified folder path.
    Args:              dfs (dict[str, pd.DataFrame]): A dictionary where the key is the filename and the value is the corresponding dataframe. This is designed a way that you don't need to add .csv extension to the filename in the key, it will be added automatically.
    folder_path (str): The path to the folder where the CSV files should be saved. """
    for file, df in dfs.items():
        print(f"Saving {file} to {folder_path}/{file}.csv")
        df.to_csv(f"{folder_path}/{file}.csv", index=False)
        print(f"{file}.csv saved successfully.")
    print("All dataframes saved successfully.")

def remove_duplicates_and_log(dfs: dict[str, pd.DataFrame], num_of_last_columns_to_ignore: int = 0, log_file: str = "duplicate_log.txt") -> dict[str, pd.DataFrame]:
    """Removes duplicates from each dataframe in the dictionary and logs the number of duplicates removed for each dataframe.
    Args:
        dfs (dict[str, pd.DataFrame]): A dictionary where the key is the filename and the value is the corresponding dataframe.
        num_of_last_columns_to_ignore (int): The number of last columns to ignore when checking for duplicates. Default is 0.
        log_file (str): The name of the log file where the duplicate removal information will be saved. Default is "duplicate_log.txt".
    Returns:
        dict[str, pd.DataFrame]: A dictionary containing the cleaned dataframes with duplicates removed.
    """
    cleaned_dfs = {}
    with open(log_file, "w") as f:
        for file, df in dfs.items():
            print(f"Removing duplicates from {file}...")
            before = df.shape[0]
            if num_of_last_columns_to_ignore > 0:
                subset_cols = df.columns[:-num_of_last_columns_to_ignore]
                cleaned_dfs[file] = df.drop_duplicates(subset=subset_cols, keep='first').reset_index(drop=True)
            else:
                cleaned_dfs[file] = df.drop_duplicates(keep='first').reset_index(drop=True)
            after = cleaned_dfs[file].shape[0]
            f.write(f"Removed {before-after} duplicates from {file} at {datetime.datetime.now(datetime.timezone.utc).isoformat()}\n")
            print(f"Removed {before-after} duplicates from {file} at {datetime.datetime.now(datetime.timezone.utc).isoformat()}")
    return cleaned_dfs

def check_nulls_in_dfs(dfs: dict[str, pd.DataFrame]) -> None:
    """Checks for null values in each dataframe in the dictionary and prints the column name, number of null values, and data type for columns that contain null values.
    Args:
        dfs (dict[str, pd.DataFrame]): A dictionary where the key is the filename and the value is the corresponding dataframe.
    """
    for key, df in dfs.items():
        print(f"DataFrame: {key}")
        for col in df.columns:
            if df[col].isnull().sum() > 0:
                print(f"Column: {col} has {df[col].isnull().sum()} null values and the column data type is {df[col].dtype}")
        print("=" * 40)



# bucket = "lalit-analytics-olist-etl-5c97c252-ddf0-4e44-a787-91c0119ceff7"
# files = [
#     "orders.csv",
#     "order_items.csv",]
# path_to_read = "bronze/olist/raw/"
# path_to_write = "bronze/olist/"
# for file in files:
#     generate_and_upload_metadata(bucket, path_to_read, path_to_write, file)

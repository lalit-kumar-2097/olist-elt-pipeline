"""
In this file we will be using almost all our pre-defined functions to extract bronze data
from S3, cleaning it, filling NULLs and adding inconsistency flags
and then save those dataframes as CSVs in the Silver Layer Folder inside S3.
"""

# Importing necessary libraries and modules
import pandas as pd
from custom_data_loader import DataProcessor
from custom_utils import print_df, print_dfs_head, print_summary, generate_and_upload_metadata, dfs_to_folder, remove_duplicates_and_log, check_nulls_in_dfs
from custom_bronze_functions import convert_datetime_columns, mandatory_computed_columns, mandatory_rename_columns_in_products_table, fill_nulls_with_median, clean_descriptive_nulls, flag_order_inconsistencies


# Initializing bucket and files to collect from S3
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
    "product_category_name_translation.csv"
]

# Creating an instance of the DataProcessor class and read the data from S3
loader = DataProcessor(bucket)
raw_dfs = loader.s3_to_df(files)

# Checking our imports — OPTIONAL
print_summary(raw_dfs, include_null_percentage=False)

# exporting this raw data to the raw_data folder — OPTIONAL
dfs_to_folder(raw_dfs, 'raw_data')

# Now we will follow the steps from bronze_to_silver_roadmap.pdf

#Section A - Setting up the data
# 1. Data Profiling and saving metadata of ingested folder to s3-
loader.generate_metadata_for_folder(
    path_to_read = 'bronze/olist/raw/', path_to_write = 'bronze/olist/'
)

# 2. Removing Duplicates and logging them locally for now in duplicate_log.text
cleaned_dfs = remove_duplicates_and_log(raw_dfs, num_of_last_columns_to_ignore = 5)

# Section B - Formatting Datetime Correctly in all tables/dfs
# 3. convert columns that are likely to be datetime
cleaned_dfs = convert_datetime_columns(cleaned_dfs)

# 4. Set ‘is_incomplete_record’ to False for all the tables
cleaned_dfs = mandatory_computed_columns(cleaned_dfs)

# Section C - Null Handling in Tables— products, order_reviews, orders
# 5. Checking Nulls and Printing Them — This is a bit optional but 
# good to know what we are going to clean.
print_df(
    cleaned_dfs["products"][cleaned_dfs["products"]['product_weight_g'].isnull()] \
    .merge(cleaned_dfs["order_items"], on="product_id", how="inner") \
    .merge(cleaned_dfs["orders"], on="order_id", how="inner")
)

# 6. Products Table mandatory renaming—
cleaned_dfs['products'] = mandatory_rename_columns_in_products_table(cleaned_dfs['products'])

# 7. Products Table Cleaning, first issue—
# Filling numric columns of products table with help of a pre-defined function.
numeric_columns = ['product_weight_g', 'product_length_cm', 'product_height_cm', 'product_width_cm']
cleaned_dfs['products'] = fill_nulls_with_median(cleaned_dfs['products'], numeric_columns, group_by_column='product_category_name')

# 8. Products Table Cleaning, second and third issues—
category_columns = ['product_category_name']
descriptive_numeric_columns = ['product_name_length', 'product_description_length', 'product_photos_qty']
cleaned_dfs['products'] = clean_descriptive_nulls(cleaned_dfs['products'],category_columns,descriptive_numeric_columns)

# 9. For order_reviews table — We will leave the NULLs as is—

# 10. For orders table— the NULLs make sense but fixing other issues as documented in PDF
cleaned_dfs['orders'] = flag_order_inconsistencies(cleaned_dfs['orders'])

print_summary(cleaned_dfs)
print('-' * 200)
print_df(cleaned_dfs['orders'])
print('-' * 200)

# Exporting to Silver Layer
silver_folder = 'silver/olist/cleaned/'
loader.dfs_to_s3_folder(dfs = cleaned_dfs, folder_path = silver_folder)

# Data Profiling and saving metadata of uploaded silver folder to s3-
loader.generate_metadata_for_folder(
    'silver/olist/cleaned/','silver/olist/'
)


print("END OF SCRIPT")


'''
This is the first step of the ETL process, where we read raw data from S3 and perform basic cleaning.
Using some custom functions and classes defined in utils.py and data_loader.py, we read the CSV files from S3, strip any trailing spaces from string columns, and print a summary of the dataframes.
'''

# 1. Import necessary libraries and modules
import pandas as pd
from custom_data_loader import DataProcessor
from custom_utils import print_summary, print_df, summary_for_dfs, print_dfs_head
from custom_bronze_functions import convert_datetime_columns, mandatory_computd_columns, mandatory_rename_columns_in_products_table, fill_nulls_with_median, clean_descriptive_nulls

# 2. Define the S3 bucket and files to read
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

# 3. Profiling the data before cleaning
'''Using our '''


# 3. Create an instance of the DataProcessor class and read the data from S3
loader = DataProcessor(bucket)
raw_dfs = loader.s3_to_df(files)

# 4. Print the summary of the dataframes
print_summary(raw_dfs)
print(f'Dataframes read from S3: {list(raw_dfs.keys())}')

# 5. Now, the cleaning begins.
# #We can perform any necessary cleaning steps here, such as handling missing values, removing duplicates, or transforming data types.

# starting with removing duplicates
cleaned_dfs = {}
for file, df in raw_dfs.items():
    before = df.shape[0]        
    cleaned_dfs[file] = df.drop_duplicates().reset_index(drop=True)
    after = cleaned_dfs[file].shape[0]
    print(f"Removed {before-after} duplicates from {file}")

# 6. Print the summary of the cleaned dataframes
print_summary(cleaned_dfs)

# 7. Logging the deleted number of duplicates
with open("duplicate_log.txt", "w") as f:
    for file, df in cleaned_dfs.items():
        before = raw_dfs[file].shape[0]
        after = df.shape[0]
        f.write(f"Removed {before-after} duplicates from {file}\n")

# checking the head of cleaned dataframes
print_dfs_head(cleaned_dfs)








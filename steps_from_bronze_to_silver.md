## STEPS After ingesting data using our DataProcessor class from custom_data_loader.py and Saving Raw Folders using dfs_to_folder function from custom_utils.py

  

### <mark>Section A - Setting up the data</mark>

  

1. Data Profiling and saving metadata of ingested folder to s3 using - <mark>generate_and_upload_metadata function from utils.py</mark>

  

2. Function - <mark>remove_duplicates_and_log from utils.py</mark> to remove duplicates

  

### <mark>Section B - Formatting Datetime Correctly in all tables/dfs</mark>

  

3. Function - <mark>convert_datetime_columns from custom_bronze_functions.py</mark> to convert columns that are likely to be datetime

  

4. Function - <mark>mandatory_computed_columns from custom_bronze_functions.py</mark> to set 'is_incomplete_record' to False for all the tables

  

### <mark>Section C - Null Handling in Tables— products, order_reviews, orders</mark>

  

5. Used Functions - 'check_nulls_in_dfs' to check NULLS in all the tables

Also, performed some EDA like—

```
raw_dfs["products"][raw_dfs["products"]['product_weight_g'].isnull()] \

.merge(raw_dfs["order_items"], on="product_id", how="inner") \

.merge(raw_dfs["orders"], on="order_id", how="inner")

```

  

### For <mark>products</mark> table —

  

6. Function — <mark>mandatory_rename_columns_in_products_table from custom_bronze_functions.py</mark>

  

The Products Table have three more issues—

First, missing some numeric info for two rows but these products were sold in the orders table so we can't drop them so we will use that category's MEDIAN to fill those rows.

  

Second, 610 rows missing some computed values in columns ['product_name_length', 'product_description_length', 'product_photos_qty'] and also missing the product_name so it can't be computed.

  

Third, among these 610 some rows are missing the 'product_category_name' as well so we will fill 'unknown' here.

  

7. Function - <mark>fill_nulls_with_median from custom_bronze_functions.py</mark> for first issue

  

8. Function - <mark>clean_descriptive_nulls from custom_bronze_functions.py</mark> for second and third issue

  

### For <mark>order_reviews</mark> table

  

9. We will leave NULLs as is in order_review table as these are <mark>empty comment_title and comment_message</mark>

  

### For <mark>orders</mark> table

  

The columns with NULL values in the Orders table acutally do make sense as the reflect the order_status column like— canceled, invoiced or processing

  

But there were two major issues with the Orders table—

First, rows where the <mark>order status is 'canceled'</mark> but there is a <mark>delivery_date to the customer</mark>.

Second, Case where order is marked as delivered but the approval timestamp is missing. This is another inconsistency that should be flagged.

  

10. Function - <mark>flag_order_inconsistencies from custom_bronze_functions.py</mark> for first and second issue combined. This will create <mark>'has_status_delivery_conflict'</mark> and <mark>'has_missing_approval_timestamp'</mark> columns in the orders table with inconsistency flagged.

  

## Now our DataFrames are ready to be exported to SILVER FOLDER in S3
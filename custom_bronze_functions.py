# This file contains custom functions for the bronze layer of the ETL process.
# It includes functions to change datetime columns to datetime format in a dictionary of dataframes.
# It also includes a function to add mandatory columns to the dataframes in the dictionary.
# A function to rename columns in the products table to match the expected column names in the silver layer.
# A function to fill null values in specified numeric columns using group-level median and overall column median as fallback, while also flagging rows that originally had nulls by updating 'is_incomplete_record'.

import pandas as pd

# from custom_bronze_functions import convert_datetime_columns, mandatory_computed_columns, mandatory_rename_columns_in_products_table, fill_nulls_with_median, clean_descriptive_nulls, flag_order_inconsistencies

def convert_datetime_columns(dfs: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """Converts columns that are likely to be datetime to actual datetime format in a dictionary of dataframes.
    Args:        dfs (dict[str, pd.DataFrame]): A dictionary where keys are dataframe names and values are the corresponding dataframes.
    Returns:        dict[str, pd.DataFrame]: A dictionary with the same keys as the input, but with datetime columns converted to datetime format.
    
    Use this in while processing data from bronze to silver layer.
    """
    new_dfs = {}
    for file, df in dfs.items():
        df_copy = df.copy()
        datetime_columns = [col for col in df.columns if 
                            'timestamp' in col.lower() 
                            or '_at' in col.lower()
                            or '_date' in col.lower()]
        for col in datetime_columns:
            df_copy[col] = pd.to_datetime(df_copy[col], errors='coerce', utc=True).astype("datetime64[us, UTC]")
        new_dfs[file] = df_copy
    return new_dfs

def mandatory_computed_columns(dfs: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """
    Adds mandatory column to the dfs in the dictionary.
    This will just add a column to the dfs with column name as 'is_incomplete_record' and value as False.
    This column will be used in the silver layer to identify incomplete records and flag them as True.
    """
    new_dfs = {}
    for file, df in dfs.items():
        df_copy = df.copy()
        df_copy['is_incomplete_record'] = False
        new_dfs[file] = df_copy
    return new_dfs

def mandatory_rename_columns_in_products_table(df: pd.DataFrame):
    """
    Renames columns in the dataframe to match the expected column names in the silver layer.
    This will just rename columns with common misspellings or variations to the expected column names.
    For example, if a column is named 'product_name_lenght', it will be renamed to 'product_name_length'.
    Primiraly designed for the products table.
    """
    df_copy = df.copy()
    rename_mapping = {
        'product_name_lenght': 'product_name_length',
        'product_description_lenght': 'product_description_length'
    }
    df_copy.rename(columns=rename_mapping, inplace=True)
    return df_copy

def fill_nulls_with_median(
        df: pd.DataFrame,
        numeric_columns: list[str],
        group_by_column: str | None = None
        ) -> pd.DataFrame:
    """
    Fills null values in specified numeric columns using:
    1. Group-level median (if group_by_column is provided)
    2. Overall column median as fallback

    Also flags rows that originally had nulls by updating
    'is_incomplete_record'.

    Parameters
    ----------
    df : pd.DataFrame
    numeric_columns : list[str]
        List of numeric columns to impute
    group_by_column : str | None
        Column to group by for median calculation (optional)

    Returns
    -------
    pd.DataFrame
    """

    df_copy = df.copy()

    # Keep only valid numeric columns that exist in dataframe
    valid_cols = [col for col in numeric_columns if col in df_copy.columns]

    if not valid_cols:
        return df_copy

    # Capture original null mask BEFORE filling
    original_null_mask = df_copy[valid_cols].isnull().any(axis=1)

    for col in valid_cols:

        if group_by_column and group_by_column in df_copy.columns:
            # Fill using group median
            df_copy[col] = (
                df_copy
                .groupby(group_by_column)[col]
                .transform(lambda x: x.fillna(x.median()))
            )

        # Global median fallback
        overall_median = df_copy[col].median()
        df_copy[col] = df_copy[col].fillna(overall_median)

    # Preserve previous flags
    if 'is_incomplete_record' in df_copy.columns:
        df_copy['is_incomplete_record'] |= original_null_mask
    else:
        df_copy['is_incomplete_record'] = original_null_mask

    return df_copy

def clean_descriptive_nulls(
    df: pd.DataFrame,
    category_columns: list[str],
    descriptive_numeric_columns: list[str]
) -> pd.DataFrame:
    """
    Cleans descriptive nulls in a table.
    Primiraly designed for the products table, but can be used for any table with descriptive nulls.

    - Fills null values in category columns with 'unknown'
    - Fills null values in descriptive numeric columns with 0
    - Preserves and updates 'is_incomplete_record' flag
      for rows that originally had null values

    Parameters
    ----------
    df : pd.DataFrame
    category_columns : list[str]
        List of categorical columns to clean
    descriptive_numeric_columns : list[str]
        List of numeric descriptive columns to clean

    Example usage:
            category_columns = ['product_category_name']
            descriptive_numeric_columns = ['product_name_length', 'product_description_length', 'product_photos_qty']
        copy_dfs['products'] = clean_descriptive_nulls(copy_dfs['products'], category_columns, descriptive_numeric_columns)
    Returns
    -------
    pd.DataFrame
    """

    df_copy = df.copy()

    # --- 1️⃣ Handle category columns ---
    valid_category_cols = [
        col for col in category_columns if col in df_copy.columns
    ]

    if valid_category_cols:
        category_null_mask = df_copy[valid_category_cols].isnull().any(axis=1)

        df_copy[valid_category_cols] = (
            df_copy[valid_category_cols].fillna('unknown')
        )
    else:
        category_null_mask = pd.Series(False, index=df_copy.index)

    # --- 2️⃣ Handle descriptive numeric columns ---
    valid_numeric_cols = [
        col for col in descriptive_numeric_columns if col in df_copy.columns
    ]

    if valid_numeric_cols:
        numeric_null_mask = (
            df_copy[valid_numeric_cols].isnull().any(axis=1)
        )

        df_copy[valid_numeric_cols] = (
            df_copy[valid_numeric_cols].fillna(0)
        )
    else:
        numeric_null_mask = pd.Series(False, index=df_copy.index)

    # --- 3️⃣ Combine masks ---
    combined_mask = category_null_mask | numeric_null_mask

    # --- 4️⃣ Preserve existing flags ---
    if 'is_incomplete_record' in df_copy.columns:
        df_copy['is_incomplete_record'] |= combined_mask
    else:
        df_copy['is_incomplete_record'] = combined_mask

    return df_copy

def flag_order_inconsistencies(df: pd.DataFrame) -> pd.DataFrame:
    """
    Flags data quality issues in an orders DataFrame.

    1. Flags orders that are 'canceled' but have a delivery date.
    2. Flags orders that are 'delivered' but missing an approval timestamp.

    Adds/updates:
    - is_incomplete_record (preserves previous flags)
    - has_status_delivery_conflict
    - has_missing_approval_timestamp

    Returns:
        df_copy: DataFrame with flags added.
    """
    df_copy = df.copy()

    # 1️⃣ Canceled orders with delivery date
    canceled_with_delivery = (
        (df_copy['order_status'] == 'canceled') &
        (df_copy['order_delivered_customer_date'].notna())
    )
    df_copy['has_status_delivery_conflict'] = canceled_with_delivery
    if 'is_incomplete_record' in df_copy.columns:
        df_copy['is_incomplete_record'] |= canceled_with_delivery
    else:
        df_copy['is_incomplete_record'] = canceled_with_delivery

    # 2️⃣ Delivered orders missing approval timestamp
    delivered_missing_approval = (
        (df_copy['order_status'] == 'delivered') &
        (df_copy['order_approved_at'].isna())
    )
    df_copy['has_missing_approval_timestamp'] = delivered_missing_approval
    if 'is_incomplete_record' in df_copy.columns:
        df_copy['is_incomplete_record'] |= delivered_missing_approval
    else:
        df_copy['is_incomplete_record'] = delivered_missing_approval

    return df_copy


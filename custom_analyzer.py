import pandas as pd

def summary_for_dfs(dfs: dict[str, pd.DataFrame], include_null_percentage: bool = True) -> pd.DataFrame:
    temp_1 = []
    for file, df in dfs.items():
        # Improved counting of datetime and date columns
        no_datetime_cols = df.select_dtypes(include=["datetime","datetime64","datetime64[us, UTC]"]).shape[1]
        no_date_cols = 0
        row = {
            "table_name": file,
            "no_rows": df.shape[0],
            "no_columns": df.shape[1],
            "no_nulls": df.isnull().sum().sum(),
            "no_duplicates": df.duplicated().sum(),            
            "no_date_cols": no_date_cols,
            "no_datetime_cols": no_datetime_cols,
            "null_percentage": df.isnull().mean() * 100
        }
        if not include_null_percentage:
            row.pop("null_percentage")
        temp_1.append(row)
    return pd.DataFrame(temp_1).sort_values(by='no_rows', ascending=True)
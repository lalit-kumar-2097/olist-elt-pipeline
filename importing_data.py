import kagglehub
from custom_utils import print_df, summary_for_dfs
# Download latest version
# path = kagglehub.dataset_download("olistbr/brazilian-ecommerce")

# print("Path to dataset files:", path)

import pandas as pd

df = pd.read_csv("raw_files/customers.csv")

from custom_utils import print_summary

print_df(df)
print_summary({'customers': df})
# print_summary({'customers': df})



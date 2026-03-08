from pyspark.sql import DataFrame
from typing import List

def check_no_nulls(df: DataFrame, columns: List[str]) -> None:
    """Assert no nulls in specified columns."""
    for col in columns:
        null_count = df.filter(df[col].isNull()).count()
        print(f"Nulls in {col}: {null_count}")
        assert null_count == 0, f"Column {col} has nulls!"

def check_unique_column(df: DataFrame, column: str) -> None:
    """Assert all values in column are unique."""
    total = df.count()
    unique = df.select(column).distinct().count()
    print(f"Total rows: {total}, Unique {column}: {unique}")
    assert total == unique, f"Column {column} has duplicates!"

def check_value_range(df: DataFrame, column: str, min_value, max_value) -> None:
    """Assert all values in column are within [min_value, max_value]."""
    out_of_range = df.filter((df[column] < min_value) | (df[column] > max_value)).count()
    print(f"Out of range in {column}: {out_of_range}")
    assert out_of_range == 0, f"Column {column} has values out of range!"

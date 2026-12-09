from pyspark.sql import DataFrame


def handle_missing_values(
    df: DataFrame,
    columns: list | None = None
) -> DataFrame:
    return df.dropna(subset=columns)


def remove_duplicates(df: DataFrame) -> DataFrame:
    return df.dropDuplicates()


def preprocess_data(
    df: DataFrame,
    columns: list | None = None
) -> DataFrame:
    df = handle_missing_values(df, columns)
    df = remove_duplicates(df)

    return df
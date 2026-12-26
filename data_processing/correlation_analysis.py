import math

from pyspark.sql import DataFrame
from pyspark.sql.types import NumericType


def prepare_correlation_data(
    df: DataFrame,
    column1: str,
    column2: str
) -> DataFrame:
    """Validate and prepare two numerical columns."""

    if column1 == column2:
        raise ValueError("Select two different columns.")

    for column in [column1, column2]:
        if column not in df.columns:
            raise ValueError(f"Column '{column}' does not exist.")

        if not isinstance(df.schema[column].dataType, NumericType):
            raise ValueError(f"Column '{column}' must be numeric.")

    prepared_df = df.select(column1, column2).dropna()

    return prepared_df


def calculate_correlation(
    df: DataFrame,
    column1: str,
    column2: str
) -> float:
    """Calculate the Pearson correlation coefficient."""

    if df.count() < 2:
        raise ValueError("At least two valid records are required.")

    correlation = df.stat.corr(
        column1,
        column2,
        method="pearson"
    )

    if correlation is None or not math.isfinite(correlation):
        raise ValueError("Correlation could not be calculated.")

    return float(correlation)


def run_correlation_analysis(
    df: DataFrame,
    column1: str,
    column2: str
) -> dict:
    """Run the complete correlation analysis process."""

    prepared_df = prepare_correlation_data(
        df,
        column1,
        column2
    )

    correlation = calculate_correlation(
        prepared_df,
        column1,
        column2
    )

    return {
        "column1": column1,
        "column2": column2,
        "correlation": correlation
    }
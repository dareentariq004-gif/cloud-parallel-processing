from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType, FloatType, DoubleType


def get_row_count(df: DataFrame) -> int:
    return df.count()


def get_column_count(df: DataFrame) -> int:
    return len(df.columns)


def get_data_types(df: DataFrame) -> dict:
    return dict(df.dtypes)


def get_missing_values(df: DataFrame) -> dict:
    expressions = []

    for field in df.schema.fields:
        column = df[field.name]
        condition = column.isNull()

        if isinstance(field.dataType, (FloatType, DoubleType)):
            condition = condition | F.isnan(column)

        expressions.append(
            F.count(F.when(condition, 1)).alias(field.name)
        )

    if not expressions:
        return {}

    return df.agg(*expressions).first().asDict()


def get_mean_values(df: DataFrame) -> dict:
    expressions = []

    for field in df.schema.fields:
        if isinstance(field.dataType, NumericType):
            column = df[field.name]

            if isinstance(field.dataType, (FloatType, DoubleType)):
                column = F.when(~F.isnan(column), column)

            expressions.append(
                F.avg(column).alias(field.name)
            )

    if not expressions:
        return {}

    return df.agg(*expressions).first().asDict()


def profile_data(df: DataFrame) -> dict:
    return {
        "row_count": get_row_count(df),
        "column_count": get_column_count(df),
        "data_types": get_data_types(df),
        "missing_values": get_missing_values(df),
        "mean_values": get_mean_values(df)
    }
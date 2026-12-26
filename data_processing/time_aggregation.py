
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def prepare_time_data(
    df: DataFrame,
    time_col: str,
    fare_col: str,
    distance_col: str
) -> DataFrame:
    """Prepare the required columns for time aggregation."""

    required_columns = [time_col, fare_col, distance_col]

    for column in required_columns:
        if column not in df.columns:
            raise ValueError(f"Column not found: {column}")

    prepared_df = df.select(
        F.col(time_col).alias("trip_time"),
        F.col(fare_col).alias("fare"),
        F.col(distance_col).alias("distance")
    )

    prepared_df = prepared_df.withColumn(
        "trip_time",
        F.col("trip_time").cast("timestamp_ntz")
    )

    return prepared_df.dropna(
        subset=["trip_time", "fare", "distance"]
    )


def aggregate_by_hour(df: DataFrame) -> DataFrame:
    """Aggregate trips by hour."""

    return (
        df.groupBy(
            F.date_trunc("hour", "trip_time").alias("time_period")
        )
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("fare").alias("total_fare"),
            F.avg("fare").alias("avg_fare"),
            F.avg("distance").alias("avg_distance")
        )
        .orderBy("time_period")
    )


def aggregate_by_day(df: DataFrame) -> DataFrame:
    """Aggregate trips by day."""

    return (
        df.groupBy(
            F.date_trunc("day", "trip_time").alias("time_period")
        )
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("fare").alias("total_fare"),
            F.avg("fare").alias("avg_fare"),
            F.avg("distance").alias("avg_distance")
        )
        .orderBy("time_period")
    )


def aggregate_by_month(df: DataFrame) -> DataFrame:
    """Aggregate trips by month."""

    return (
        df.groupBy(
            F.date_trunc("month", "trip_time").alias("time_period")
        )
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("fare").alias("total_fare"),
            F.avg("fare").alias("avg_fare"),
            F.avg("distance").alias("avg_distance")
        )
        .orderBy("time_period")
    )


def run_time_aggregation(
    df: DataFrame,
    time_col: str,
    fare_col: str,
    distance_col: str,
    interval: str = "day"
) -> DataFrame:
    """Run time aggregation using the selected interval."""

    interval = interval.strip().lower()

    if interval not in ["hour", "day", "month"]:
        raise ValueError(
            "Invalid interval. Use 'hour', 'day', or 'month'."
        )

    prepared_df = prepare_time_data(
        df,
        time_col,
        fare_col,
        distance_col
    )

    if interval == "hour":
        return aggregate_by_hour(prepared_df)

    if interval == "day":
        return aggregate_by_day(prepared_df)

    return aggregate_by_month(prepared_df)

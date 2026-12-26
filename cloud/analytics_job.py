# Databricks notebook source
# Project: Cloud-Based Parallel Data Processing Service
# Darin's analytics implementations are included below verbatim from
# data_processing/*.py for a self-contained Databricks serverless notebook.
# To change a function, update its source module and rebuild the notebook.
import json
import math
from datetime import date, datetime
from pathlib import PurePosixPath
from uuid import uuid4



# --- Source: data_processing/data_profiler.py | Functions: get_row_count, get_column_count, get_data_types, get_missing_values, get_mean_values, profile_data ---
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


# --- Source: data_processing/data_preprocessor.py | Functions: handle_missing_values, remove_duplicates, preprocess_data ---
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


# --- Source: data_processing/linear_regression.py | Functions: prepare_regression_data, train_linear_regression, run_linear_regression ---

from pyspark.sql import DataFrame
from pyspark.sql.functions import col
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator


def prepare_regression_data(
    df: DataFrame,
    feature_col: str,
    label_col: str
) -> DataFrame:

    data = df.select(
        col(feature_col).cast("double").alias("feature"),
        col(label_col).cast("double").alias("label")
    )

    data = data.dropna()

    data = data.filter(
        (col("feature") > 0) &
        (col("label") > 0)
    )

    assembler = VectorAssembler(
        inputCols=["feature"],
        outputCol="features"
    )

    data = assembler.transform(data)

    return data.select("features", "label")


def train_linear_regression(
    df: DataFrame
) -> tuple:

    train_data, test_data = df.randomSplit(
        [0.8, 0.2],
        seed=42
    )

    regression = LinearRegression(
        featuresCol="features",
        labelCol="label"
    )

    model = regression.fit(train_data)

    predictions = model.transform(test_data)

    return model, predictions


def run_linear_regression(
    df: DataFrame,
    feature_col: str,
    label_col: str
) -> dict:

    prepared_data = prepare_regression_data(
        df, feature_col, label_col
    )

    model, predictions = train_linear_regression(
        prepared_data
    )

    evaluator = RegressionEvaluator(
        labelCol="label",
        predictionCol="prediction"
    )

    rmse = evaluator.evaluate(
        predictions,
        {evaluator.metricName: "rmse"}
    )

    r2 = evaluator.evaluate(
        predictions,
        {evaluator.metricName: "r2"}
    )

    return {
        "feature_column": feature_col,
        "label_column": label_col,
        "coefficient": float(model.coefficients[0]),
        "intercept": float(model.intercept),
        "rmse": rmse,
        "r2": r2,
        "predictions": predictions
    }



# --- Source: data_processing/k_means.py | Functions: prepare_clustering_data, train_k_means, run_k_means ---

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator


def prepare_clustering_data(
    df: DataFrame,
    feature_cols: list[str]
) -> DataFrame:
    """Prepare and scale features for K-Means clustering."""

    if not feature_cols:
        raise ValueError("Feature columns must not be empty.")

    if len(set(feature_cols)) != len(feature_cols):
        raise ValueError("Feature columns must be unique.")

    for col in feature_cols:
        if col not in df.columns:
            raise ValueError(f"Column not found: {col}")

        if not isinstance(df.schema[col].dataType, NumericType):
            raise ValueError(f"Column must be numeric: {col}")

    # Select the required columns
    prepared_df = df.select(*feature_cols)

    # Remove missing values
    prepared_df = prepared_df.dropna()

    # Remove negative and infinite values
    for col in feature_cols:
        prepared_df = prepared_df.filter(
            (F.col(col) >= 0) &
            (F.col(col) < float("inf"))
        )

    if not prepared_df.take(1):
        raise ValueError("No valid data available for clustering.")

    # Combine features into one vector
    assembler = VectorAssembler(
        inputCols=feature_cols,
        outputCol="raw_features"
    )

    assembled_df = assembler.transform(prepared_df)

    # Scale the features
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withStd=True,
        withMean=True
    )

    scaler_model = scaler.fit(assembled_df)
    scaled_df = scaler_model.transform(assembled_df)

    return scaled_df


def train_k_means(
    df: DataFrame,
    k: int = 3
) -> tuple:
    """Train a K-Means model and generate cluster predictions."""

    if not isinstance(k, int) or k < 2:
        raise ValueError("K must be an integer greater than or equal to 2.")

    if df.select("features").distinct().limit(k).count() < k:
        raise ValueError("Not enough distinct feature vectors.")

    kmeans = KMeans(
        featuresCol="features",
        predictionCol="prediction",
        k=k,
        maxIter=20,
        seed=42
    )

    model = kmeans.fit(df)
    predictions = model.transform(df)

    return model, predictions


def run_k_means(
    df: DataFrame,
    feature_cols: list[str],
    k: int = 3
) -> dict:
    """Run the complete K-Means clustering process."""

    # Prepare the data
    prepared_df = prepare_clustering_data(
        df,
        feature_cols
    )

    # Train the model
    model, predictions = train_k_means(
        prepared_df,
        k
    )

    # Evaluate clustering quality
    evaluator = ClusteringEvaluator(
        featuresCol="features",
        predictionCol="prediction",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean"
    )

    if predictions.select("prediction").distinct().count() < 2:
        raise ValueError("Silhouette evaluation requires at least two clusters.")

    silhouette_score = evaluator.evaluate(predictions)

    # Extract cluster centers
    cluster_centers = [
        center.tolist()
        for center in model.clusterCenters()
    ]

    # Count records in each cluster
    cluster_sizes = {
        int(row["prediction"]): int(row["count"])
        for row in predictions.groupBy("prediction").count().collect()
    }

    # Return the final results
    return {
        "feature_columns": feature_cols,
        "k": k,
        "silhouette_score": float(silhouette_score),
        "cluster_centers": cluster_centers,
        "cluster_sizes": cluster_sizes,
        "predictions": predictions
    }



# --- Source: data_processing/correlation_analysis.py | Functions: prepare_correlation_data, calculate_correlation, run_correlation_analysis ---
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


# --- Source: data_processing/time_aggregation.py | Functions: prepare_time_data, aggregate_by_hour, aggregate_by_day, aggregate_by_month, run_time_aggregation ---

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



# --- Cloud job orchestration ---
INPUT_ROOT = "/Volumes/workspace/default/cloud_parallel_data/input/"
OUTPUT_ROOT = "/Volumes/workspace/default/cloud_parallel_data/output/"
OPERATIONS = {
    "Data Profiling", "Data Preprocessing", "Linear Regression",
    "K-Means Clustering", "Correlation Analysis", "Time Aggregation",
    "Run All Analytics",
}


def safe_json_value(value):
    """Make the saved JSON standards-compliant; avoid Spark DataFrames."""
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {str(k): safe_json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [safe_json_value(v) for v in value]
    if hasattr(value, "item"):
        return safe_json_value(value.item())
    return value


def ensure_columns(df, names):
    for name in names:
        if not isinstance(name, str) or not name.strip() or name not in df.columns:
            raise ValueError("Missing required dataset column: " + str(name))


def analytics_result(df, operation, params):
    if operation == "Linear Regression":
        feature = params.get("feature_col", "trip_distance")
        label = params.get("label_col", "fare_amount")
        ensure_columns(df, [feature, label])
        r = run_linear_regression(df, feature, label)
        predictions = r.pop("predictions")
        r["predictions_preview"] = [
            row.asDict(recursive=True)
            for row in predictions.select("label", "prediction").limit(10).collect()
        ]
        return safe_json_value(r)

    if operation == "K-Means Clustering":
        features = params.get("feature_cols", ["trip_distance", "fare_amount"])
        k = int(params.get("k", 3))
        if not isinstance(features, list) or len(features) != 2 or not 2 <= k <= 8:
            raise ValueError("Use 2 feature columns and k between 2 and 8.")
        ensure_columns(df, features)
        r = run_k_means(df, features, k)
        # Predictions are a distributed Spark DataFrame, not JSON-serializable.
        predictions = r.pop("predictions")
        r["predictions_preview"] = [
            row.asDict(recursive=True) for row in predictions.select(
                *features, "prediction"
            ).limit(10).collect()
        ]
        return safe_json_value(r)

    if operation == "Correlation Analysis":
        c1 = params.get("column1", "trip_distance")
        c2 = params.get("column2", "fare_amount")
        ensure_columns(df, [c1, c2])
        return safe_json_value(run_correlation_analysis(df, c1, c2))

    if operation == "Time Aggregation":
        time_col = params.get("time_col", "tpep_pickup_datetime")
        fare_col = params.get("fare_col", "fare_amount")
        distance_col = params.get("distance_col", "trip_distance")
        interval = params.get("interval", "day")
        ensure_columns(df, [time_col, fare_col, distance_col])
        aggregated = run_time_aggregation(
            df, time_col, fare_col, distance_col, interval=interval
        )
        total_periods = aggregated.count()
        return safe_json_value({
            "interval": interval,
            "period_count": total_periods,
            "rows_preview": [row.asDict(recursive=True)
                             for row in aggregated.limit(50).collect()],
        })

    raise ValueError("Analytics operation not supported: " + operation)


def main():
    dbutils.widgets.text("input_path", "")
    dbutils.widgets.text("operation", "Data Profiling")
    dbutils.widgets.text("options_json", "{}")

    input_path = dbutils.widgets.get("input_path").strip()
    operation = dbutils.widgets.get("operation").strip()
    options_text = dbutils.widgets.get("options_json")
    params = json.loads(options_text)
    if not isinstance(params, dict):
        raise ValueError("Invalid analytics parameters.")

    if operation not in OPERATIONS:
        raise ValueError("Operation not supported: " + operation)

    if not input_path.startswith(INPUT_ROOT):
        raise ValueError("Input must be in the project cloud Volume.")
    filename = input_path[len(INPUT_ROOT):]
    if (not filename or "/" in filename or "\\" in filename or ".." in filename or
        PurePosixPath(filename).suffix.lower() not in {".csv", ".json", ".parquet"}):
        raise ValueError("Invalid input file path.")

    extension = PurePosixPath(filename).suffix.lower()
    if extension == ".csv":
        df = spark.read.option("header", True).option("inferSchema", True).csv(input_path)
    elif extension == ".json":
        df = spark.read.json(input_path)
    else:
        df = spark.read.parquet(input_path)

    original_count = df.count()
    cleaned_path = None
    if operation == "Data Preprocessing":
        df = preprocess_data(df)
        cleaned_path = OUTPUT_ROOT + uuid4().hex + "_prepared.parquet"
        df.write.mode("errorifexists").parquet(cleaned_path)

    # Five useful measures, calculated by Darin's original profiling functions.
    measures = profile_data(df)
    summary = {
        "operation": operation,
        "input_path": input_path,
        "original_row_count": original_count,
        "row_count": measures["row_count"],
        "column_count": measures["column_count"],
        "column_types": measures["data_types"],
        "missing_values": measures["missing_values"],
        "numeric_means": measures["mean_values"],
    }
    if cleaned_path:
        summary["prepared_dataset_path"] = cleaned_path
        summary["rows_removed"] = original_count - measures["row_count"]

    if operation == "Run All Analytics":
        tasks = ["Linear Regression", "K-Means Clustering",
                 "Correlation Analysis", "Time Aggregation"]
        summary["analytics"] = {
            task: analytics_result(df, task, params) for task in tasks
        }
    elif operation not in {"Data Profiling", "Data Preprocessing"}:
        summary["analytics"] = {
            operation: analytics_result(df, operation, params)
        }

    output_path = OUTPUT_ROOT + uuid4().hex + "_summary.json"
    summary = safe_json_value(summary)
    dbutils.fs.put(output_path,
        json.dumps(summary, ensure_ascii=False, allow_nan=False), False)

    print("Cloud Spark Analytics: PASS")
    print("Operation:", operation)
    print("Output Path:", output_path)
    dbutils.notebook.exit(json.dumps({
        "status": "SUCCESS", "output_path": output_path,
        "operation": operation,
    }))


main()

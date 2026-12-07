
"""
Data Loader Module
Project: Cloud-Based Parallel Data Processing Service
Department: Data Processing & Analytics

Supports CSV, JSON, and Parquet file formats.
"""

from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import StructType


SUPPORTED_FORMATS = ("csv", "json", "parquet")


def validate_file_path(file_path: str) -> Path:
    """Validate that the local input file exists."""

    path = Path(file_path)

    if not path.exists():
        raise FileNotFoundError(
            f"File not found: {file_path}"
        )

    if not path.is_file():
        raise ValueError(
            f"Path is not a file: {file_path}"
        )

    return path.resolve()


def detect_file_format(file_path: str) -> str:
    """Detect the file format from its extension."""

    file_format = Path(file_path).suffix.lower().lstrip(".")

    if file_format not in SUPPORTED_FORMATS:
        raise ValueError(
            f"Unsupported file format: {file_format}. "
            f"Supported formats: {SUPPORTED_FORMATS}"
        )

    return file_format


def load_csv(
    spark: SparkSession,
    file_path: str,
    header: bool = True,
    infer_schema: bool = True,
    delimiter: str = ",",
    schema: StructType | None = None
) -> DataFrame:
    """Load a CSV file into a Spark DataFrame."""

    path = validate_file_path(file_path)

    reader = (
        spark.read
        .option("header", header)
        .option("inferSchema", infer_schema)
        .option("delimiter", delimiter)
        .option("mode", "FAILFAST")
    )

    if schema is not None:
        reader = reader.schema(schema)

    return reader.csv(str(path))


def load_json(
    spark: SparkSession,
    file_path: str,
    multiline: bool = False,
    schema: StructType | None = None
) -> DataFrame:
    """Load a JSON file into a Spark DataFrame."""

    path = validate_file_path(file_path)

    reader = (
        spark.read
        .option("multiLine", multiline)
        .option("mode", "FAILFAST")
    )

    if schema is not None:
        reader = reader.schema(schema)

    return reader.json(str(path))


def load_parquet(
    spark: SparkSession,
    file_path: str
) -> DataFrame:
    """Load a Parquet file into a Spark DataFrame."""

    path = validate_file_path(file_path)

    return spark.read.parquet(str(path))


def load_data(
    spark: SparkSession,
    file_path: str,
    file_format: str | None = None,
    **options
) -> DataFrame:
    """Load data using automatic or explicit format selection."""

    path = validate_file_path(file_path)

    if file_format is None:
        file_format = detect_file_format(str(path))
    else:
        file_format = file_format.strip().lower()

    if file_format not in SUPPORTED_FORMATS:
        raise ValueError(
            f"Unsupported file format: {file_format}"
        )

    print(f"Loading file: {path.name}")
    print(f"File format: {file_format.upper()}")

    if file_format == "csv":
        df = load_csv(spark, str(path), **options)

    elif file_format == "json":
        df = load_json(spark, str(path), **options)

    else:
        df = load_parquet(spark, str(path), **options)

    print("DataFrame created successfully.")

    return df

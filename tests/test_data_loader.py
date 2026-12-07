
"""
Data Loader Validation Tests.

Project: Cloud-Based Parallel Data Processing Service
Department: Data Processing & Analytics
Mission 4: Data Loading
"""

import sys
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.errors import AnalysisException


PROJECT_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(PROJECT_ROOT))

from data_processing.spark_session import create_spark_session
from data_processing.data_loader import load_data


# ============================================================
# Configuration
# ============================================================

PARQUET_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "yellow_tripdata_2024-01.parquet"
)

CSV_PATH = (
    PROJECT_ROOT
    / "data"
    / "samples"
    / "sample_trips.csv"
)

JSON_PATH = (
    PROJECT_ROOT
    / "data"
    / "samples"
    / "sample_trips.json"
)

EXPECTED_PARQUET_ROWS = 2964624
EXPECTED_PARQUET_COLUMNS = 19

EXPECTED_SAMPLE_ROWS = 5

EXPECTED_SAMPLE_COLUMNS = [
    "trip_id",
    "passenger_count",
    "trip_distance",
    "fare_amount",
]

EXPECTED_SAMPLE_DATA = [
    (1, 1, 2.5, 12.5),
    (2, 2, 5.0, 22.0),
    (3, 1, 1.8, 9.5),
    (4, 3, 8.2, 35.0),
    (5, 2, 3.4, 16.0),
]


# ============================================================
# Helper Functions
# ============================================================

def print_section(title):
    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)


def validate_sample_dataframe(df):

    assert isinstance(df, DataFrame), (
        "Expected a Spark DataFrame."
    )

    assert df.count() == EXPECTED_SAMPLE_ROWS, (
        "Unexpected sample record count."
    )

    assert set(df.columns) == set(
        EXPECTED_SAMPLE_COLUMNS
    ), "Unexpected sample columns."


def normalize_sample(df):

    return df.select(
        F.col("trip_id").cast("long").alias("trip_id"),

        F.col("passenger_count").cast("long").alias(
            "passenger_count"
        ),

        F.col("trip_distance").cast("double").alias(
            "trip_distance"
        ),

        F.col("fare_amount").cast("double").alias(
            "fare_amount"
        ),
    )


def collect_sample(df):

    normalized_df = normalize_sample(df)

    return [
        tuple(row)
        for row in normalized_df.orderBy("trip_id").collect()
    ]


# ============================================================
# DL01 - Parquet Loading
# ============================================================

def test_parquet_loading(spark):

    print_section("DL01 - PARQUET LOADING")

    df = load_data(
        spark,
        str(PARQUET_PATH),
        file_format="parquet",
    )

    assert isinstance(df, DataFrame)

    row_count = df.count()
    column_count = len(df.columns)

    print(f"File: {PARQUET_PATH.name}")
    print(f"Records: {row_count:,}")
    print(f"Columns: {column_count}")
    print(f"Partitions: {df.rdd.getNumPartitions()}")

    df.printSchema()

    assert row_count == EXPECTED_PARQUET_ROWS, (
        "Incorrect Parquet record count."
    )

    assert column_count == EXPECTED_PARQUET_COLUMNS, (
        "Incorrect Parquet column count."
    )

    print("PASS: Parquet loading completed successfully.")

    return df


# ============================================================
# DL02 - CSV Loading
# ============================================================

def test_csv_loading(spark):

    print_section("DL02 - CSV LOADING")

    df = load_data(
        spark,
        str(CSV_PATH),
        file_format="csv",
        header=True,
        infer_schema=True,
        delimiter=",",
    )

    validate_sample_dataframe(df)

    df.printSchema()
    df.show(truncate=False)

    assert collect_sample(df) == EXPECTED_SAMPLE_DATA, (
        "CSV content does not match expected data."
    )

    print("PASS: CSV loading completed successfully.")

    return df


# ============================================================
# DL03 - JSON Loading
# ============================================================

def test_json_loading(spark):

    print_section("DL03 - JSON LOADING")

    df = load_data(
        spark,
        str(JSON_PATH),
        file_format="json",
        multiline=False,
    )

    validate_sample_dataframe(df)

    df.printSchema()
    df.show(truncate=False)

    assert collect_sample(df) == EXPECTED_SAMPLE_DATA, (
        "JSON content does not match expected data."
    )

    print("PASS: JSON loading completed successfully.")

    return df


# ============================================================
# DL04 - Data Consistency
# ============================================================

def test_data_consistency(csv_df, json_df):

    print_section("DL04 - DATA CONSISTENCY")

    csv_data = collect_sample(csv_df)
    json_data = collect_sample(json_df)

    assert csv_data == json_data, (
        "CSV and JSON contents are different."
    )

    print(f"CSV Records: {len(csv_data)}")
    print(f"JSON Records: {len(json_data)}")

    print("PASS: Record counts are identical.")
    print("PASS: Column values are identical.")
    print("PASS: Data consistency verified.")


# ============================================================
# DL05 - Automatic Format Detection
# ============================================================

def test_automatic_format_detection(spark):

    print_section("DL05 - AUTOMATIC FORMAT DETECTION")

    parquet_df = load_data(
        spark,
        str(PARQUET_PATH),
    )

    csv_df = load_data(
        spark,
        str(CSV_PATH),
        header=True,
        infer_schema=True,
        delimiter=",",
    )

    json_df = load_data(
        spark,
        str(JSON_PATH),
        multiline=False,
    )

    assert parquet_df.count() == EXPECTED_PARQUET_ROWS

    assert len(parquet_df.columns) == EXPECTED_PARQUET_COLUMNS

    validate_sample_dataframe(csv_df)
    validate_sample_dataframe(json_df)

    assert collect_sample(csv_df) == EXPECTED_SAMPLE_DATA
    assert collect_sample(json_df) == EXPECTED_SAMPLE_DATA

    print("PASS: Parquet format detected automatically.")
    print("PASS: CSV format detected automatically.")
    print("PASS: JSON format detected automatically.")

    return parquet_df, csv_df, json_df


# ============================================================
# DL06 - Explicit Format Selection
# ============================================================

def test_explicit_format_selection(
    spark,
    automatic_parquet,
    automatic_csv,
    automatic_json,
):

    print_section("DL06 - EXPLICIT FORMAT SELECTION")

    explicit_parquet = load_data(
        spark,
        str(PARQUET_PATH),
        file_format="PARQUET",
    )

    explicit_csv = load_data(
        spark,
        str(CSV_PATH),
        file_format="CSV",
        header=True,
        infer_schema=True,
        delimiter=",",
    )

    explicit_json = load_data(
        spark,
        str(JSON_PATH),
        file_format="JSON",
        multiline=False,
    )

    assert explicit_parquet.schema == automatic_parquet.schema

    assert explicit_parquet.count() == EXPECTED_PARQUET_ROWS

    assert explicit_csv.schema == automatic_csv.schema

    assert explicit_json.schema == automatic_json.schema

    assert collect_sample(explicit_csv) == collect_sample(
        automatic_csv
    )

    assert collect_sample(explicit_json) == collect_sample(
        automatic_json
    )

    print("PASS: Explicit Parquet format.")
    print("PASS: Explicit CSV format.")
    print("PASS: Explicit JSON format.")
    print("PASS: Case-insensitive format selection.")
    print("PASS: Automatic and explicit loading are consistent.")


# ============================================================
# DL07 - Missing File Handling
# ============================================================

def test_missing_file(spark):

    print_section("DL07 - MISSING FILE HANDLING")

    missing_path = (
        PROJECT_ROOT
        / "data"
        / "samples"
        / "nonexistent_file.csv"
    )

    assert not missing_path.exists(), (
        "The missing-file test path already exists."
    )

    try:

        df = load_data(
            spark,
            str(missing_path),
            file_format="csv",
        )

        df.count()

    except FileNotFoundError as error:

        print(f"Expected Error: {type(error).__name__}")
        print(f"Message: {error}")
        print("PASS: Missing file handled correctly.")

    except AnalysisException as error:

        if error.getErrorClass() != "PATH_NOT_FOUND":
            raise

        print(f"Expected Error: {error.getErrorClass()}")
        print("PASS: Missing file handled correctly.")

    else:

        raise AssertionError(
            "Missing file was not rejected."
        )


# ============================================================
# DL08 - Unsupported Format Handling
# ============================================================

def test_unsupported_format(spark):

    print_section("DL08 - UNSUPPORTED FORMAT HANDLING")

    try:

        df = load_data(
            spark,
            str(CSV_PATH),
            file_format="unsupported_format",
        )

        df.count()

    except ValueError as error:

        assert "Unsupported file format" in str(error)

        print(f"Expected Error: {type(error).__name__}")
        print(f"Message: {error}")
        print("PASS: Unsupported format rejected.")

    else:

        raise AssertionError(
            "Unsupported format was not rejected."
        )


# ============================================================
# Main Function
# ============================================================

def main():

    print_section("DATA LOADER VALIDATION TESTS")

    spark = create_spark_session(
        app_name="DataLoaderTest",
        master="local[*]",
        log_level="WARN",
    )

    try:

        print(f"Spark Version: {spark.version}")

        print(f"Spark Master: {spark.sparkContext.master}")

        print(
            "Default Parallelism:",
            spark.sparkContext.defaultParallelism,
        )

        # DL01
        test_parquet_loading(spark)

        # DL02
        csv_df = test_csv_loading(spark)

        # DL03
        json_df = test_json_loading(spark)

        # DL04
        test_data_consistency(csv_df, json_df)

        # DL05
        automatic_parquet, automatic_csv, automatic_json = (
            test_automatic_format_detection(spark)
        )

        # DL06
        test_explicit_format_selection(
            spark,
            automatic_parquet,
            automatic_csv,
            automatic_json,
        )

        # DL07
        test_missing_file(spark)

        # DL08
        test_unsupported_format(spark)

        print_section("FINAL TEST SUMMARY")

        print("DL01 - Parquet Loading: PASS")
        print("DL02 - CSV Loading: PASS")
        print("DL03 - JSON Loading: PASS")
        print("DL04 - Data Consistency: PASS")
        print("DL05 - Automatic Format Detection: PASS")
        print("DL06 - Explicit Format Selection: PASS")
        print("DL07 - Missing File Handling: PASS")
        print("DL08 - Unsupported Format Handling: PASS")

        print("\nTotal Tests: 8")
        print("Passed Tests: 8")
        print("Failed Tests: 0")
        print("Success Rate: 100%")

        print_section(
            "ALL DATA LOADER TESTS COMPLETED SUCCESSFULLY"
        )

        print(f"\nSpark UI: {spark.sparkContext.uiWebUrl}")

        input("\nPress Enter to stop Spark...")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()

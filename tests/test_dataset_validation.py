
import sys
import hashlib
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import NumericType, FloatType, DoubleType


# Project root
PROJECT_ROOT = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(PROJECT_ROOT))

from data_processing.spark_session import create_spark_session


# ============================================================
# HELPER FUNCTIONS
# ============================================================

def print_section(title):
    print("\n" + "=" * 70)
    print(title)
    print("=" * 70)


def calculate_percentage(count, total):
    if total == 0:
        return 0.0

    return (count / total) * 100


def calculate_file_hash(file_path):
    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:
        for chunk in iter(
            lambda: file.read(1024 * 1024), b""
        ):
            sha256.update(chunk)

    return sha256.hexdigest()


def find_dataset():
    # Allow an explicit dataset path.
    if len(sys.argv) > 1:
        file_path = Path(sys.argv[1]).resolve()

        if not file_path.is_file():
            raise FileNotFoundError(file_path)

        return file_path

    # Search for the January 2024 dataset.
    data_directory = PROJECT_ROOT / "data"

    files = sorted(
        data_directory.rglob(
            "yellow_tripdata_2024-01.parquet"
        )
    )

    if len(files) == 1:
        return files[0]

    if len(files) > 1:
        raise RuntimeError(
            "Multiple matching datasets found. "
            "Specify the dataset path explicitly."
        )

    raise FileNotFoundError(
        "January 2024 Yellow Taxi dataset was not found."
    )


# ============================================================
# V01 AND V02 - MISSING VALUES AND NaN VALUES
# ============================================================

def validate_missing_values(df, row_count):

    null_expressions = [
        F.count(
            F.when(F.col(column).isNull(), 1)
        ).alias(f"null_{index}")

        for index, column in enumerate(df.columns)
    ]

    floating_columns = [
        field.name
        for field in df.schema.fields
        if isinstance(
            field.dataType,
            (FloatType, DoubleType)
        )
    ]

    nan_expressions = [
        F.count(
            F.when(F.isnan(F.col(column)), 1)
        ).alias(f"nan_{index}")

        for index, column in enumerate(floating_columns)
    ]

    statistics = df.agg(
        *(null_expressions + nan_expressions)
    ).first()

    # V01 - NULL Values

    print_section("V01 - MISSING VALUES")

    print(
        f"{'Column':<30}"
        f"{'NULL Count':>15}"
        f"{'NULL %':>15}"
    )

    print("-" * 60)

    total_nulls = 0
    columns_with_nulls = 0

    for index, column in enumerate(df.columns):

        null_count = statistics[f"null_{index}"]

        percentage = calculate_percentage(
            null_count,
            row_count
        )

        total_nulls += null_count

        if null_count > 0:
            columns_with_nulls += 1

        print(
            f"{column:<30}"
            f"{null_count:>15,}"
            f"{percentage:>14.4f}%"
        )

        assert 0 <= null_count <= row_count

    print("\nTotal NULL Values:", total_nulls)
    print("Columns with NULL Values:", columns_with_nulls)

    print("PASS: NULL value inspection completed.")

    # V02 - NaN Values

    print_section("V02 - NaN VALUES")

    print(
        f"{'Column':<30}"
        f"{'NaN Count':>15}"
        f"{'NaN %':>15}"
    )

    print("-" * 60)

    total_nan = 0

    for index, column in enumerate(floating_columns):

        nan_count = statistics[f"nan_{index}"]

        percentage = calculate_percentage(
            nan_count,
            row_count
        )

        total_nan += nan_count

        print(
            f"{column:<30}"
            f"{nan_count:>15,}"
            f"{percentage:>14.4f}%"
        )

        assert 0 <= nan_count <= row_count

    print("\nTotal NaN Values:", total_nan)

    print(
        "Floating-Point Columns Checked:",
        len(floating_columns)
    )

    print("PASS: NaN value inspection completed.")


# ============================================================
# V03 - DUPLICATE RECORDS
# ============================================================

def validate_duplicate_records(df, row_count):

    print_section("V03 - DUPLICATE RECORDS")

    distinct_count = df.distinct().count()

    duplicate_count = row_count - distinct_count

    duplicate_rate = calculate_percentage(
        duplicate_count,
        row_count
    )

    print(f"Total Records: {row_count:,}")
    print(f"Distinct Records: {distinct_count:,}")
    print(f"Duplicate Records: {duplicate_count:,}")
    print(f"Duplicate Rate: {duplicate_rate:.4f}%")

    assert 0 <= distinct_count <= row_count
    assert duplicate_count >= 0

    print("PASS: Duplicate record inspection completed.")


# ============================================================
# V04 AND V05 - NEGATIVE AND ZERO VALUES
# ============================================================

def validate_negative_zero_values(df, row_count):

    numeric_columns = [
        field.name
        for field in df.schema.fields
        if isinstance(field.dataType, NumericType)
    ]

    assert numeric_columns, "No numeric columns found."

    negative_expressions = [
        F.count(
            F.when(F.col(column) < 0, 1)
        ).alias(f"negative_{index}")

        for index, column in enumerate(numeric_columns)
    ]

    zero_expressions = [
        F.count(
            F.when(F.col(column) == 0, 1)
        ).alias(f"zero_{index}")

        for index, column in enumerate(numeric_columns)
    ]

    statistics = df.agg(
        *(negative_expressions + zero_expressions)
    ).first()

    # V04 - Negative Values

    print_section("V04 - NEGATIVE VALUES")

    print(
        f"{'Column':<30}"
        f"{'Negative Count':>15}"
        f"{'Negative %':>15}"
    )

    print("-" * 60)

    total_negative = 0

    for index, column in enumerate(numeric_columns):

        negative_count = statistics[f"negative_{index}"]

        percentage = calculate_percentage(
            negative_count,
            row_count
        )

        total_negative += negative_count

        print(
            f"{column:<30}"
            f"{negative_count:>15,}"
            f"{percentage:>14.4f}%"
        )

        assert 0 <= negative_count <= row_count

    print("\nTotal Negative Values:", total_negative)

    print("PASS: Negative value inspection completed.")

    # V05 - Zero Values

    print_section("V05 - ZERO VALUES")

    print(
        f"{'Column':<30}"
        f"{'Zero Count':>15}"
        f"{'Zero %':>15}"
    )

    print("-" * 60)

    total_zero = 0

    for index, column in enumerate(numeric_columns):

        zero_count = statistics[f"zero_{index}"]

        percentage = calculate_percentage(
            zero_count,
            row_count
        )

        total_zero += zero_count

        print(
            f"{column:<30}"
            f"{zero_count:>15,}"
            f"{percentage:>14.4f}%"
        )

        assert 0 <= zero_count <= row_count

    print("\nTotal Zero Values:", total_zero)

    print(
        "Numeric Columns Checked:",
        len(numeric_columns)
    )

    print("PASS: Zero value inspection completed.")


# ============================================================
# V06 - INVALID TRIP DURATION
# ============================================================

def validate_trip_duration(df, row_count):

    print_section("V06 - INVALID TRIP DURATION")

    duration_df = df.withColumn(
    "trip_duration_seconds",
    F.expr(
        "timestampdiff(SECOND, "
        "tpep_pickup_datetime, "
        "tpep_dropoff_datetime)"
    )
)

    duration = F.col("trip_duration_seconds")

    statistics = duration_df.agg(

        F.count(
            F.when(duration.isNull(), 1)
        ).alias("null_duration"),

        F.count(
            F.when(duration < 0, 1)
        ).alias("negative_duration"),

        F.count(
            F.when(duration == 0, 1)
        ).alias("zero_duration"),

        F.count(
            F.when(duration > 0, 1)
        ).alias("positive_duration"),

        F.count(
            F.when(duration > 86400, 1)
        ).alias("over_24_hours"),

        F.min(duration).alias("minimum"),

        F.max(duration).alias("maximum"),

        F.avg(duration).alias("average")

    ).first()

    conditions = {
        "NULL Duration":
            statistics["null_duration"],

        "Negative Duration":
            statistics["negative_duration"],

        "Zero Duration":
            statistics["zero_duration"],

        "Positive Duration":
            statistics["positive_duration"],

        "Duration Over 24 Hours":
            statistics["over_24_hours"]
    }

    print(
        f"{'Condition':<30}"
        f"{'Count':>15}"
        f"{'Percentage':>15}"
    )

    print("-" * 60)

    for condition, count in conditions.items():

        percentage = calculate_percentage(
            count,
            row_count
        )

        print(
            f"{condition:<30}"
            f"{count:>15,}"
            f"{percentage:>14.4f}%"
        )

    print("\nDuration Statistics (Seconds)")
    print("-" * 60)

    print("Minimum:", statistics["minimum"])
    print("Maximum:", statistics["maximum"])
    print("Average:", statistics["average"])

    classified_count = (
        statistics["null_duration"]
        + statistics["negative_duration"]
        + statistics["zero_duration"]
        + statistics["positive_duration"]
    )

    assert classified_count == row_count

    assert (
        statistics["over_24_hours"]
        <= statistics["positive_duration"]
    )

    print("\nPASS: Duration classification is consistent.")
    print("PASS: Trip duration inspection completed.")


# ============================================================
# V07 - DATE RANGE VALIDATION
# ============================================================

def validate_date_range(df, row_count):

    print_section("V07 - DATE RANGE VALIDATION")

    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")

    statistics = df.agg(

        F.min(pickup).alias("earliest_pickup"),

        F.max(pickup).alias("latest_pickup"),

        F.min(dropoff).alias("earliest_dropoff"),

        F.max(dropoff).alias("latest_dropoff"),

        F.count(
            F.when(pickup.isNull(), 1)
        ).alias("null_pickup"),

        F.count(
            F.when(dropoff.isNull(), 1)
        ).alias("null_dropoff")

    ).first()

    print("\nPickup Date Range")
    print("-" * 60)

    print("Earliest Pickup:", statistics["earliest_pickup"])
    print("Latest Pickup:", statistics["latest_pickup"])

    print("\nDropoff Date Range")
    print("-" * 60)

    print("Earliest Dropoff:", statistics["earliest_dropoff"])
    print("Latest Dropoff:", statistics["latest_dropoff"])

    print("\nMissing Timestamps")
    print("-" * 60)

    print("NULL Pickup:", statistics["null_pickup"])
    print("NULL Dropoff:", statistics["null_dropoff"])

    print("\nMonthly Pickup Distribution")
    print("-" * 60)

    monthly_distribution = (

        df.withColumn(
            "pickup_month",
            F.date_format(pickup, "yyyy-MM")
        )

        .groupBy("pickup_month")
        .count()
        .orderBy("pickup_month")

    )

    monthly_distribution.show(
        truncate=False
    )

    monthly_total = monthly_distribution.agg(
        F.sum("count").alias("total")
    ).first()["total"]

    assert monthly_total == row_count

    print("\nPASS: Monthly record count is consistent.")
    print("PASS: Date range inspection completed.")


# ============================================================
# V08 - DATASET INTEGRITY
# ============================================================

def validate_dataset_integrity(
    df,
    row_count,
    initial_schema,
    initial_columns,
    initial_partitions,
    file_path,
    initial_hash
):

    print_section("V08 - DATASET INTEGRITY")

    final_row_count = df.count()

    final_schema = df.schema

    final_columns = df.columns

    final_partitions = df.rdd.getNumPartitions()

    final_hash = calculate_file_hash(file_path)

    checks = {

        "Record Count Unchanged":
            final_row_count == row_count,

        "Schema Unchanged":
            final_schema == initial_schema,

        "Columns Unchanged":
            final_columns == initial_columns,

        "Partitions Unchanged":
            final_partitions == initial_partitions,

        "Original File Unchanged":
            final_hash == initial_hash

    }

    print(f"Initial Record Count: {row_count:,}")
    print(f"Final Record Count: {final_row_count:,}")

    print("\nInitial Partitions:", initial_partitions)
    print("Final Partitions:", final_partitions)

    print("\nInitial SHA-256:", initial_hash)
    print("Final SHA-256:  ", final_hash)

    print("\nIntegrity Checks")
    print("-" * 60)

    for check_name, passed in checks.items():

        status = "PASS" if passed else "FAIL"

        print(f"{status}: {check_name}")

    assert all(checks.values()), (
        "Dataset integrity check failed."
    )

    print("\nPASS: Dataset integrity inspection completed.")


# ============================================================
# MAIN FUNCTION
# ============================================================

def main():

    file_path = find_dataset()

    spark = create_spark_session(
        app_name="DatasetValidationTest",
        master="local[*]"
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print_section("DATASET VALIDATION TEST")

        print("Dataset Path:", file_path)
        print("Spark Version:", spark.version)
        print("Spark Master:", spark.sparkContext.master)

        # Capture original file hash before reading.
        initial_hash = calculate_file_hash(file_path)

        # Load the original dataset.
        df = spark.read.parquet(str(file_path))

        # Capture initial dataset properties.
        row_count = df.count()
        initial_schema = df.schema
        initial_columns = list(df.columns)
        initial_partitions = df.rdd.getNumPartitions()

        print(f"Total Records: {row_count:,}")
        print("Total Columns:", len(initial_columns))
        print("Initial Partitions:", initial_partitions)

        assert row_count > 0, "Dataset is empty."

        required_columns = {
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime"
        }

        assert required_columns.issubset(df.columns), (
            "Required timestamp columns are missing."
        )

        # V01 and V02
        validate_missing_values(df, row_count)

        # V03
        validate_duplicate_records(df, row_count)

        # V04 and V05
        validate_negative_zero_values(df, row_count)

        # V06
        validate_trip_duration(df, row_count)

        # V07
        validate_date_range(df, row_count)

        # V08
        validate_dataset_integrity(
            df,
            row_count,
            initial_schema,
            initial_columns,
            initial_partitions,
            file_path,
            initial_hash
        )

        print_section(
            "ALL DATASET VALIDATION TESTS "
            "COMPLETED SUCCESSFULLY"
        )

        print("Completed Validation Tests: 8/8")
        print("Validation Execution Status: PASS")

        print("\nSpark UI:", spark.sparkContext.uiWebUrl)

        input("\nPress Enter to stop Spark...")

    finally:

        spark.stop()


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    main()

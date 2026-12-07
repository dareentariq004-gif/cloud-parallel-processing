
from pathlib import Path

from data_processing.spark_session import create_spark_session


def main():
    # Define the dataset path
    project_root = Path(__file__).resolve().parents[1]

    dataset_path = (
        project_root
        / "data"
        / "raw"
        / "yellow_tripdata_2024-01.parquet"
    )

    print("=" * 70)
    print("NYC YELLOW TAXI - DATASET INSPECTION")
    print("=" * 70)

    # Verify that the dataset exists
    if not dataset_path.is_file():
        raise FileNotFoundError(dataset_path)

    print("\nDataset Path:", dataset_path)
    print("File Size (MB):", round(dataset_path.stat().st_size / 1000000, 2))

    # Create SparkSession
    spark = create_spark_session(
        app_name="DatasetInspectionTest",
        master="local[2]",
        log_level="WARN"
    )

    try:
        # Load the dataset
        print("\n[1] Loading Parquet Dataset")

        df = spark.read.parquet(dataset_path.as_uri())

        print("Dataset loaded successfully.")

        # Display dataset schema
        print("\n[2] Dataset Schema")
        df.printSchema()

        # Calculate dataset dimensions
        print("\n[3] Dataset Dimensions")

        row_count = df.count()
        column_count = len(df.columns)

        print("Number of Rows:", row_count)
        print("Number of Columns:", column_count)

        # Display column names
        print("\n[4] Column Names")

        for index, column in enumerate(df.columns, start=1):
            print(f"{index}. {column}")

        # Display data types
        print("\n[5] Column Data Types")

        for column, data_type in df.dtypes:
            print(f"{column}: {data_type}")

        # Display sample records
        print("\n[6] Sample Records")
        df.show(5, truncate=False, vertical=True)

        # Inspect partitions
        print("\n[7] Partition Information")

        print("Number of Partitions:", df.rdd.getNumPartitions())
        print("Default Parallelism:", spark.sparkContext.defaultParallelism)
        print("Spark Master:", spark.sparkContext.master)

        # Basic validation
        print("\n[8] Basic Validation")

        assert row_count > 0, "Dataset is empty."
        print("PASS: Dataset is not empty.")

        assert column_count > 0, "Dataset has no columns."
        print("PASS: Dataset contains columns.")

        required_columns = {
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "passenger_count",
            "trip_distance",
            "fare_amount",
            "total_amount"
        }

        missing_columns = required_columns - set(df.columns)

        assert not missing_columns, (
            f"Missing required columns: {missing_columns}"
        )

        print("PASS: Required columns are available.")

        print("\n" + "=" * 70)
        print("ALL BASIC DATASET INSPECTION TESTS PASSED")
        print("=" * 70)

        print("\nSpark UI:", spark.sparkContext.uiWebUrl)

        input("\nPress Enter to stop Spark...")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

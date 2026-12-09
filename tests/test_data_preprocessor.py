from data_processing.spark_session import create_spark_session
from data_processing.data_loader import load_data
from data_processing.data_profiler import profile_data
from data_processing.data_preprocessor import (
    handle_missing_values,
    remove_duplicates,
    preprocess_data
)


spark = create_spark_session(
    app_name="DataPreprocessorTest",
    master="local[2]"
)

try:
    # Test 1: Small dataset
    print("\nTest 1: Small Dataset")

    data = [
        (1, 10.0),
        (2, None),
        (3, 20.0),
        (3, 20.0),
        (4, float("nan")),
        (5, 30.0)
    ]

    df = spark.createDataFrame(
        data,
        ["id", "amount"]
    )

    print("\nOriginal Data:")
    df.show()

    # Test missing values
    missing_cleaned = handle_missing_values(df)

    assert missing_cleaned.count() == 4
    print("Handling Missing Values: PASS")

    # Test duplicate records
    duplicates_cleaned = remove_duplicates(df)

    assert duplicates_cleaned.count() == 5
    print("Removing Duplicates: PASS")

    # Test both operations
    cleaned_df = preprocess_data(df)

    assert cleaned_df.count() == 3
    assert df.count() == 6

    print("Combined Preprocessing: PASS")

    print("\nCleaned Data:")
    cleaned_df.show()

    # Test 2: Real dataset
    print("\nTest 2: NYC Taxi Dataset")

    df = load_data(
        spark,
        "data/raw/yellow_tripdata_2024-01.parquet"
    )

    original_count = df.count()

    cleaned_df = preprocess_data(df)

    report = profile_data(cleaned_df)

    cleaned_count = report["row_count"]

    assert 0 < cleaned_count <= original_count
    assert report["column_count"] == 19
    assert all(
        value == 0
        for value in report["missing_values"].values()
    )
    assert cleaned_df.dropDuplicates().count() == cleaned_count

    print("\nOriginal Rows:", original_count)
    print("Cleaned Rows:", cleaned_count)
    print("Removed Rows:", original_count - cleaned_count)

    print("\nCleaned Dataset Profile:")

    for metric, value in report.items():
        print(f"\n{metric}:")
        print(value)

    print("\nAll tests passed.")

    input("\nPress Enter to stop Spark...")

finally:
    spark.stop()
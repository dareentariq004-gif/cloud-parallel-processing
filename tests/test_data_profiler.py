from data_processing.spark_session import create_spark_session
from data_processing.data_loader import load_data
from data_processing.data_profiler import profile_data


spark = create_spark_session(
    app_name="DataProfilerTest",
    master="local[2]"
)

try:
    # Test 1: Small dataset
    print("\nTest 1: Small Dataset")

    data = [
        (1, "A", 10.0),
        (2, "B", 20.0),
        (3, None, None),
        (4, "A", 30.0),
        (5, "B", float("nan"))
    ]

    df = spark.createDataFrame(
        data,
        ["id", "category", "amount"]
    )

    df.show()

    report = profile_data(df)

    assert report["row_count"] == 5
    print("Row Count: PASS")

    assert report["column_count"] == 3
    print("Column Count: PASS")

    assert report["data_types"] == {
        "id": "bigint",
        "category": "string",
        "amount": "double"
    }
    print("Data Types: PASS")

    assert report["missing_values"] == {
        "id": 0,
        "category": 1,
        "amount": 2
    }
    print("Missing Values: PASS")

    assert report["mean_values"] == {
        "id": 3.0,
        "amount": 20.0
    }
    print("Mean Values: PASS")

    print("\nSmall dataset tests passed.")

    # Test 2: Real dataset
    print("\nTest 2: NYC Taxi Dataset")

    df = load_data(
        spark,
        "data/raw/yellow_tripdata_2024-01.parquet"
    )

    report = profile_data(df)

    assert report["row_count"] == 2964624
    assert report["column_count"] == 19

    for metric, value in report.items():
        print(f"\n{metric}:")
        print(value)

    print("\nAll tests passed.")

    input("\nPress Enter to stop Spark...")

finally:
    spark.stop()

import math

from data_processing.spark_session import create_spark_session
from data_processing.data_loader import load_parquet
from data_processing.data_preprocessor import preprocess_data

from data_processing.linear_regression import (
    prepare_regression_data,
    train_linear_regression,
    run_linear_regression
)


spark = create_spark_session(
    app_name="LinearRegressionTest",
    master="local[2]"
)

try:

    # Create sample data: y = 3x + 5
    sample_data = [
        (float(x), float(3 * x + 5))
        for x in range(1, 101)
    ]

    sample_data.extend([
        (None, 10.0),
        (2.0, None),
        (-1.0, 5.0),
        (0.0, 5.0),
        (3.0, -5.0)
    ])

    sample_df = spark.createDataFrame(
        sample_data,
        ["trip_distance", "fare_amount"]
    )

    # LR01: Data Preparation
    prepared_df = prepare_regression_data(
        sample_df,
        feature_col="trip_distance",
        label_col="fare_amount"
    )

    assert prepared_df.columns == ["features", "label"]

    print("LR01: Data Preparation - PASSED")

    # LR02: Invalid Values
    assert prepared_df.count() == 100

    print("LR02: Invalid Values - PASSED")

    # LR03: Model Training
    model, predictions = train_linear_regression(
        prepared_df
    )

    assert abs(model.coefficients[0] - 3.0) < 0.001
    assert abs(model.intercept - 5.0) < 0.001
    assert predictions.count() > 0

    print("LR03: Model Training - PASSED")

    # LR04: Model Evaluation
    sample_results = run_linear_regression(
        sample_df,
        feature_col="trip_distance",
        label_col="fare_amount"
    )

    assert sample_results["rmse"] < 0.001
    assert sample_results["r2"] > 0.999

    print("LR04: Model Evaluation - PASSED")

    # LR05: Real Dataset
    df = load_parquet(
        spark,
        "data/raw/yellow_tripdata_2024-01.parquet"
    )

    cleaned_df = preprocess_data(df)

    results = run_linear_regression(
        cleaned_df,
        feature_col="trip_distance",
        label_col="fare_amount"
    )

    assert math.isfinite(results["coefficient"])
    assert math.isfinite(results["intercept"])
    assert math.isfinite(results["rmse"])
    assert math.isfinite(results["r2"])
    assert results["rmse"] >= 0
    assert results["predictions"].count() > 0

    print("LR05: Real Dataset - PASSED")

    print("\nLinear Regression Results:")

    for key, value in results.items():
        if key != "predictions":
            print(f"{key}: {value}")

    print("\nSample Predictions:")

    results["predictions"].show(10, truncate=False)

    print("\nAll tests passed.")

    input("\nPress Enter to stop Spark...")

finally:
    spark.stop()

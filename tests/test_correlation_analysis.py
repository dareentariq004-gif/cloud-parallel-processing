import math

from data_processing.spark_session import create_spark_session
from data_processing.data_loader import load_data
from data_processing.correlation_analysis import (
    prepare_correlation_data,
    run_correlation_analysis
)


def expect_value_error(function):
    """Verify that an operation raises ValueError."""

    try:
        function()
    except ValueError:
        return

    raise AssertionError("Expected ValueError was not raised.")


def main():

    spark = create_spark_session(
        app_name="CorrelationAnalysisTest",
        master="local[2]"
    )

    try:

        # CA01 - Positive Correlation
        df = spark.createDataFrame(
            [(1, 2), (2, 4), (3, 6), (4, 8)],
            ["x", "y"]
        )

        result = run_correlation_analysis(df, "x", "y")

        assert math.isclose(
            result["correlation"], 1.0, abs_tol=1e-9
        )

        print("CA01 - Positive Correlation: PASSED")

        # CA02 - Negative Correlation
        negative_df = spark.createDataFrame(
            [(1, 8), (2, 6), (3, 4), (4, 2)],
            ["x", "y"]
        )

        result = run_correlation_analysis(
            negative_df, "x", "y"
        )

        assert math.isclose(
            result["correlation"], -1.0, abs_tol=1e-9
        )

        print("CA02 - Negative Correlation: PASSED")

        # CA03 - No Linear Correlation
        zero_df = spark.createDataFrame(
            [(1, 1), (2, 2), (3, 2), (4, 1)],
            ["x", "y"]
        )

        result = run_correlation_analysis(
            zero_df, "x", "y"
        )

        assert math.isclose(
            result["correlation"], 0.0, abs_tol=1e-9
        )

        print("CA03 - No Linear Correlation: PASSED")

        # CA04 - Missing Values Handling
        missing_df = spark.createDataFrame(
            [
                (1.0, 2.0),
                (2.0, 4.0),
                (None, 6.0),
                (4.0, None),
                (float("nan"), 10.0)
            ],
            ["x", "y"]
        )

        prepared_df = prepare_correlation_data(
            missing_df, "x", "y"
        )

        assert prepared_df.count() == 2

        print("CA04 - Missing Values Handling: PASSED")

        # CA05 - Invalid Column
        expect_value_error(
            lambda: run_correlation_analysis(
                df, "x", "invalid_column"
            )
        )

        print("CA05 - Invalid Column: PASSED")

        # CA06 - Non-Numeric Column
        text_df = spark.createDataFrame(
            [(1, "A"), (2, "B")],
            ["x", "y"]
        )

        expect_value_error(
            lambda: run_correlation_analysis(
                text_df, "x", "y"
            )
        )

        print("CA06 - Non-Numeric Column: PASSED")

        # CA07 - Same Column
        expect_value_error(
            lambda: run_correlation_analysis(
                df, "x", "x"
            )
        )

        print("CA07 - Same Column: PASSED")

        # CA08 - Insufficient Records
        small_df = spark.createDataFrame(
            [(1, 2)],
            ["x", "y"]
        )

        expect_value_error(
            lambda: run_correlation_analysis(
                small_df, "x", "y"
            )
        )

        print("CA08 - Insufficient Records: PASSED")

        # CA09 - Constant Column
        constant_df = spark.createDataFrame(
            [(1, 5), (2, 5), (3, 5)],
            ["x", "y"]
        )

        expect_value_error(
            lambda: run_correlation_analysis(
                constant_df, "x", "y"
            )
        )

        print("CA09 - Constant Column: PASSED")

        # CA10 - Real Dataset Analysis
        real_df = load_data(
            spark,
            "data/raw/yellow_tripdata_2024-01.parquet"
        )

        result = run_correlation_analysis(
            real_df,
            "trip_distance",
            "fare_amount"
        )

        assert -1.0 <= result["correlation"] <= 1.0

        print("\nReal Dataset Results:")
        print("-" * 50)

        for key, value in result.items():
            print(f"{key}: {value}")

        print("CA10 - Real Dataset Analysis: PASSED")

        print("\nAll correlation analysis tests passed.")

        input("\nPress Enter to stop Spark...")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
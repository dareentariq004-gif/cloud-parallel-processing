
from pathlib import Path
from math import isclose

from data_processing.spark_session import create_spark_session
from data_processing.data_loader import load_parquet
from data_processing.time_aggregation import (
    prepare_time_data,
    run_time_aggregation
)


def main():

    spark = create_spark_session(
        app_name="TimeAggregationTest",
        master="local[2]"
    )

    try:
        print("=" * 70)
        print("TIME AGGREGATION TESTS")
        print("=" * 70)

        # Sample dataset
        sample_data = [
            ("2024-01-01 10:15:00", 10.0, 2.0),
            ("2024-01-01 10:45:00", 20.0, 4.0),
            ("2024-01-01 11:30:00", 30.0, 6.0),
            ("2024-01-02 10:20:00", 40.0, 8.0)
        ]

        columns = [
            "tpep_pickup_datetime",
            "fare_amount",
            "trip_distance"
        ]

        df = spark.createDataFrame(sample_data, columns)

        def aggregate(dataframe, interval):
            return run_time_aggregation(
                dataframe,
                time_col="tpep_pickup_datetime",
                fare_col="fare_amount",
                distance_col="trip_distance",
                interval=interval
            )

        # TA01 - Data Preparation
        prepared_df = prepare_time_data(
            df,
            "tpep_pickup_datetime",
            "fare_amount",
            "trip_distance"
        )

        assert prepared_df.count() == 4
        assert prepared_df.columns == [
            "trip_time", "fare", "distance"
        ]
        assert dict(prepared_df.dtypes)["trip_time"] == "timestamp_ntz"

        print("TA01 - Data Preparation: PASSED")

        # TA02 - Hourly Aggregation
        hourly = aggregate(df, "hour").collect()

        assert len(hourly) == 3
        assert hourly[0]["trip_count"] == 2
        assert isclose(hourly[0]["total_fare"], 30.0)
        assert isclose(hourly[0]["avg_fare"], 15.0)
        assert isclose(hourly[0]["avg_distance"], 3.0)
        assert hourly[0]["time_period"].strftime(
            "%Y-%m-%d %H:%M:%S"
        ) == "2024-01-01 10:00:00"

        print("TA02 - Hourly Aggregation: PASSED")

        # TA03 - Daily Aggregation
        daily = aggregate(df, "day").collect()

        assert len(daily) == 2
        assert daily[0]["trip_count"] == 3
        assert isclose(daily[0]["total_fare"], 60.0)
        assert isclose(daily[0]["avg_fare"], 20.0)
        assert isclose(daily[0]["avg_distance"], 4.0)

        assert daily[1]["trip_count"] == 1
        assert isclose(daily[1]["total_fare"], 40.0)

        print("TA03 - Daily Aggregation: PASSED")

        # TA04 - Monthly Aggregation
        monthly = aggregate(df, "month").collect()

        assert len(monthly) == 1
        assert monthly[0]["trip_count"] == 4
        assert isclose(monthly[0]["total_fare"], 100.0)
        assert isclose(monthly[0]["avg_fare"], 25.0)
        assert isclose(monthly[0]["avg_distance"], 5.0)

        print("TA04 - Monthly Aggregation: PASSED")

        # TA05 - Missing Values Handling
        missing_data = [
            ("2024-01-01 10:00:00", 10.0, 2.0),
            (None, 20.0, 4.0),
            ("2024-01-01 11:00:00", None, 6.0),
            ("2024-01-01 12:00:00", 40.0, None)
        ]

        missing_df = spark.createDataFrame(
            missing_data, columns
        )

        missing_result = aggregate(
            missing_df, "day"
        ).collect()

        assert len(missing_result) == 1
        assert missing_result[0]["trip_count"] == 1
        assert isclose(
            missing_result[0]["total_fare"], 10.0
        )

        print("TA05 - Missing Values Handling: PASSED")

        # TA06 - Invalid Interval Handling
        try:
            aggregate(df, "invalid")
        except ValueError:
            print("TA06 - Invalid Interval Handling: PASSED")
        else:
            raise AssertionError(
                "Invalid interval was not rejected."
            )

        # TA07 - Missing Column Handling
        try:
            run_time_aggregation(
                df,
                time_col="invalid_column",
                fare_col="fare_amount",
                distance_col="trip_distance"
            )
        except ValueError:
            print("TA07 - Missing Column Handling: PASSED")
        else:
            raise AssertionError(
                "Missing column was not rejected."
            )

        # TA08 - Real Dataset Aggregation
        print("\nLoading Real Dataset...")

        project_root = Path(__file__).resolve().parents[1]

        dataset_path = (
            project_root
            / "data"
            / "raw"
            / "yellow_tripdata_2024-01.parquet"
        )

        real_df = load_parquet(
            spark, str(dataset_path)
        )

        original_count = real_df.count()

        prepared_real_df = prepare_time_data(
            real_df,
            "tpep_pickup_datetime",
            "fare_amount",
            "trip_distance"
        )

        valid_count = prepared_real_df.count()

        print("Original Records:", original_count)
        print("Valid Records:", valid_count)
        print("Excluded Records:", original_count - valid_count)

        for interval in ["hour", "day", "month"]:

            print(f"\n{interval.upper()} AGGREGATION")

            result = aggregate(real_df, interval)
            rows = result.collect()

            total_trips = sum(
                row["trip_count"] for row in rows
            )

            assert len(rows) > 0
            assert total_trips == valid_count

            print("Number of Time Periods:", len(rows))
            print("Total Aggregated Trips:", total_trips)

            result.show(10, truncate=False)

        print("TA08 - Real Dataset Aggregation: PASSED")

        print("\n" + "=" * 70)
        print("ALL TIME AGGREGATION TESTS PASSED")
        print("=" * 70)

        print("\nSpark UI:", spark.sparkContext.uiWebUrl)

        input("\nPress Enter to stop Spark...")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

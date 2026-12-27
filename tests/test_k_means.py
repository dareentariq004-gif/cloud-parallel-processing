
from pathlib import Path

from data_processing.spark_session import create_spark_session
from data_processing.data_loader import load_parquet
from data_processing.data_preprocessor import preprocess_data

from data_processing.k_means import (
    prepare_clustering_data,
    train_k_means,
    run_k_means
)


FEATURE_COLS = ["trip_distance", "fare_amount"]

DATASET_PATH = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "raw"
    / "yellow_tripdata_2024-01.parquet"
)


def main():

    spark = create_spark_session(
        app_name="KMeansTest",
        master="local[2]"
    )

    try:

        # Create synthetic data
        sample_data = [
            (1.0, 5.0),
            (1.5, 6.0),
            (2.0, 7.0),
            (10.0, 30.0),
            (11.0, 32.0),
            (12.0, 34.0),
            (25.0, 80.0),
            (26.0, 82.0),
            (27.0, 84.0)
        ]

        sample_df = spark.createDataFrame(
            sample_data,
            FEATURE_COLS
        )

        # KM01 - Data Preparation
        print("\nKM01 - Data Preparation")

        prepared_df = prepare_clustering_data(
            sample_df,
            FEATURE_COLS
        )

        assert "raw_features" in prepared_df.columns
        assert "features" in prepared_df.columns
        assert prepared_df.count() == 9
        assert len(prepared_df.first()["features"]) == 2

        prepared_df.show(truncate=False)

        print("KM01 PASSED")

        # KM02 - Invalid Values
        print("\nKM02 - Invalid Values")

        invalid_data = [
            (1.0, 5.0),
            (2.0, 7.0),
            (None, 10.0),
            (-1.0, 5.0),
            (3.0, -10.0),
            (float("nan"), 15.0),
            (float("inf"), 20.0)
        ]

        invalid_df = spark.createDataFrame(
            invalid_data,
            FEATURE_COLS
        )

        valid_df = prepare_clustering_data(
            invalid_df,
            FEATURE_COLS
        )

        assert valid_df.count() == 2

        print("KM02 PASSED")

        # KM03 - Model Training
        print("\nKM03 - Model Training")

        model, predictions = train_k_means(
            prepared_df,
            k=3
        )

        assert len(model.clusterCenters()) == 3
        assert "prediction" in predictions.columns
        assert predictions.count() == 9
        assert predictions.select(
            "prediction"
        ).distinct().count() == 3

        predictions.select(
            "trip_distance",
            "fare_amount",
            "prediction"
        ).show()

        print("KM03 PASSED")

        # KM04 - Model Evaluation
        print("\nKM04 - Model Evaluation")

        sample_results = run_k_means(
            sample_df,
            FEATURE_COLS,
            k=3
        )

        assert sample_results["k"] == 3

        assert -1 <= sample_results["silhouette_score"] <= 1

        assert sample_results["silhouette_score"] > 0.8

        assert sorted(
            sample_results["cluster_sizes"].values()
        ) == [3, 3, 3]

        print(
            "Silhouette Score:",
            sample_results["silhouette_score"]
        )

        print(
            "Cluster Centers:",
            sample_results["cluster_centers"]
        )

        print(
            "Cluster Sizes:",
            sample_results["cluster_sizes"]
        )

        print("KM04 PASSED")

        # KM05 - Real Dataset
        print("\nKM05 - Real Dataset")

        real_df = load_parquet(
            spark,
            str(DATASET_PATH)
        )

        cleaned_df = preprocess_data(real_df)

        real_results = run_k_means(
            cleaned_df,
            FEATURE_COLS,
            k=3
        )

        assert real_results["k"] == 3

        assert -1 <= real_results["silhouette_score"] <= 1

        assert len(real_results["cluster_centers"]) == 3

        assert len(real_results["cluster_sizes"]) == 3

        total_records = sum(
            real_results["cluster_sizes"].values()
        )

        assert total_records > 0

        assert total_records == real_results[
            "predictions"
        ].count()

        print("\nReal Dataset Results")

        print(
            "Feature Columns:",
            real_results["feature_columns"]
        )

        print("K:", real_results["k"])

        print(
            "Silhouette Score:",
            real_results["silhouette_score"]
        )

        print(
            "Cluster Centers:",
            real_results["cluster_centers"]
        )

        print(
            "Cluster Sizes:",
            real_results["cluster_sizes"]
        )

        print("Total Clustered Records:", total_records)

        real_results["predictions"].select(
            "trip_distance",
            "fare_amount",
            "prediction"
        ).show(10)

        print("KM05 PASSED")

        print("\nAll tests passed.")

        input("\nPress Enter to stop Spark...")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

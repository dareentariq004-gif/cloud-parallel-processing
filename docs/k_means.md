# K-Means Clustering

## 1. Overview

K-Means is an unsupervised machine learning algorithm used to divide data into groups based on similarities between records.

In this project, K-Means is used to group taxi trips based on trip distance and fare amount using Apache Spark MLlib.

## 2. Objectives

- Implement K-Means using PySpark.
- Prepare and scale numerical features.
- Train the clustering model.
- Assign records to clusters.
- Evaluate clustering quality using Silhouette Score.
- Test the implementation using synthetic and real data.

## 3. Technical Environment

| Technology | Version |
|---|---|
| Python | 3.11.9 |
| PySpark | 3.5.7 |
| Java JDK | 17 |
| Py4J | 0.10.9.7 |
| NumPy | 1.26.4 |
| Execution Mode | Local Mode |
| Spark Master | local[2] |

No additional dependencies were required.

## 4. Project Files

- `data_processing/k_means.py`
- `tests/test_k_means.py`
- `docs/k_means.md`

## 5. Dataset

The dataset used in this task is the NYC Yellow Taxi Trip Records dataset for January 2024.

Dataset path:

`data/raw/yellow_tripdata_2024-01.parquet`

| Property | Value |
|---|---:|
| Original Rows | 2,964,624 |
| Rows After General Preprocessing | 2,824,462 |
| Rows After Clustering Preparation | 2,789,080 |
| Original Columns | 19 |
| File Format | Parquet |

## 6. Selected Features

| Feature | Description |
|---|---|
| trip_distance | Taxi trip distance |
| fare_amount | Taxi trip fare |

K-Means does not require a label column because it is an unsupervised learning algorithm.

## 7. Model Configuration

| Parameter | Value |
|---|---|
| Algorithm | K-Means |
| Number of Features | 2 |
| Number of Clusters | 3 |
| Maximum Iterations | 20 |
| Random Seed | 42 |
| Feature Scaling | StandardScaler |
| Evaluation Metric | Silhouette Score |
| Distance Measure | Squared Euclidean |

The number of clusters was selected as an initial configuration. No optimization of the number of clusters was performed.

## 8. Data Preparation

The following operations are performed before model training:

1. Validate the selected feature columns.
2. Verify that the selected columns are numeric.
3. Remove missing values.
4. Remove negative and infinite values.
5. Combine numerical features using VectorAssembler.
6. Scale the features using StandardScaler.

StandardScaler is configured with:

- `withStd=True`
- `withMean=True`

Feature scaling reduces the effect of differences in measurement units and feature ranges.

## 9. Function Interfaces

### 9.1 prepare_clustering_data()

```python
prepare_clustering_data(
    df: DataFrame,
    feature_cols: list[str]
) -> DataFrame
```

Prepares the selected features and returns a DataFrame containing the original selected columns, raw_features, and scaled features.

### 9.2 train_k_means()

```python
train_k_means(
    df: DataFrame,
    k: int = 3
) -> tuple
```

Trains the K-Means model and returns the trained model and predictions DataFrame.

### 9.3 run_k_means()

```python
run_k_means(
    df: DataFrame,
    feature_cols: list[str],
    k: int = 3
) -> dict
```

Runs the complete clustering process, evaluates the model, and returns the results.

## 10. Output Structure

| Key | Description |
|---|---|
| feature_columns | Selected feature columns |
| k | Requested number of clusters |
| silhouette_score | Clustering evaluation score |
| cluster_centers | Cluster centers in scaled feature space |
| cluster_sizes | Number of records in each predicted cluster |
| predictions | Spark DataFrame containing cluster assignments |

## 11. Integration Example

```python
from data_processing.spark_session import create_spark_session
from data_processing.data_loader import load_parquet
from data_processing.data_preprocessor import preprocess_data
from data_processing.k_means import run_k_means

spark = create_spark_session(
    app_name="KMeansExample",
    master="local[2]"
)

try:
    df = load_parquet(
        spark,
        "data/raw/yellow_tripdata_2024-01.parquet"
    )

    cleaned_df = preprocess_data(df)

    results = run_k_means(
        cleaned_df,
        feature_cols=["trip_distance", "fare_amount"],
        k=3
    )

    print(results["silhouette_score"])
    print(results["cluster_centers"])
    print(results["cluster_sizes"])

    results["predictions"].show(10)

finally:
    spark.stop()
```

## 12. Evaluation Metric

Silhouette Score measures how well records fit within their assigned clusters compared with other clusters.

Its values range from -1 to 1.

- Values close to 1 indicate well-separated clusters.
- Values close to 0 indicate overlapping clusters.
- Negative values may indicate inappropriate cluster assignments.

A high Silhouette Score does not necessarily guarantee that all clusters are meaningful.

## 13. Testing and Validation

| Test ID | Description | Status |
|---|---|---|
| KM01 | Data Preparation | Passed |
| KM02 | Invalid Values | Passed |
| KM03 | Model Training | Passed |
| KM04 | Model Evaluation | Passed |
| KM05 | Real Dataset | Passed |

### Synthetic Dataset

The synthetic dataset contains nine records representing three expected clusters.

The tests verified that:

- All nine valid records were retained.
- Invalid values were removed correctly in a separate test.
- Three clusters were generated.
- Each cluster contained three records.
- The Silhouette Score exceeded 0.8.

The exact synthetic Silhouette Score was not recorded.

Final test output:

```text
All tests passed.
```

## 14. Real Dataset Results

| Metric | Result |
|---|---:|
| Number of Clusters | 3 |
| Silhouette Score | 0.893657 |
| Total Clustered Records | 2,789,080 |

### Cluster Sizes

| Cluster | Records | Percentage |
|---|---:|---:|
| 0 | 2,484,473 | 89.0786% |
| 1 | 2 | 0.000072% |
| 2 | 304,605 | 10.9213% |
| Total | 2,789,080 | 100% |

### Cluster Centers

| Cluster | Scaled Trip Distance | Scaled Fare Amount |
|---|---:|---:|
| 0 | -0.105542 | -0.276608 |
| 1 | 1077.216319 | 1.663081 |
| 2 | 0.853768 | 2.256110 |

The cluster centers represent standardized feature values, not the original distance and fare units.

## 15. Sample Predictions

| Trip Distance | Fare Amount | Prediction |
|---:|---:|---:|
| 1.50 | 12.80 | 0 |
| 5.68 | 28.90 | 0 |
| 1.25 | 7.20 | 0 |
| 2.79 | 14.20 | 0 |
| 6.10 | 36.60 | 0 |
| 8.60 | 43.60 | 2 |
| 0.92 | 7.20 | 0 |
| 1.59 | 10.70 | 0 |
| 3.20 | 25.40 | 0 |
| 1.43 | 8.60 | 0 |

The prediction column represents the assigned cluster ID.

## 16. Results Analysis

The model achieved a Silhouette Score of approximately 0.8937.

However, the cluster distribution was highly imbalanced.

Cluster 1 contained only two records and had an extremely large standardized trip distance center.

This suggests that extreme outliers in the trip_distance column influenced the clustering results.

Although the evaluation score was high, the resulting clusters may not represent three meaningful groups of normal taxi trips.

The original implementation was retained, and the outlier issue was documented as a limitation.

## 17. Spark UI Monitoring

Application Name: `KMeansTest`

Execution Mode: `local[2]`

All functional tests completed successfully.

Detailed Spark UI metrics were not recorded because the Spark session was stopped before the monitoring information was collected.

Performance monitoring is deferred to Mission 11: Performance and Scalability Testing.

## 18. Issues and Warnings

The following Spark warning appeared during execution:

```text
WARN RowBasedKeyValueBatch: Calling spill() on
RowBasedKeyValueBatch. Will not spill but return 0.
```

The warning is related to Spark memory management and did not prevent successful completion of the tests.

## 19. Limitations

- Only two numerical features were used.
- The number of clusters was fixed at three for the experiment.
- Extreme outliers affected the cluster distribution.
- No additional outlier removal was performed.
- No Elbow Method or cluster number optimization was implemented.
- Detailed Spark UI metrics were not collected.
- Testing was performed locally.
- Cloud and distributed execution have not yet been validated.
- Application integration is still pending.
- The predictions DataFrame requires appropriate handling before API serialization.

## 20. Conclusion

The K-Means clustering module was implemented successfully using Apache Spark MLlib.

All five functional tests passed, and the model processed 2,789,080 records from the real dataset.

The model achieved a high Silhouette Score, but the cluster distribution revealed a potential outlier problem.

The module is reusable and ready for further integration and cloud testing.

**Prepared by:** Darin

**Date:** 11/12/2026

**Financial Cost:** 0 USD
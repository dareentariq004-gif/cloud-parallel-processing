# Performance and Scalability Evaluation

**Project:** Cloud-Based Parallel Data Processing Service

**Prepared by:** Darin

**Department:** Data Processing & Analytics

**Mission:** 11 — Performance and Scalability

**Date:** 21/12/2026

## 1. Introduction

In this mission, we tested the performance of two data analytics tasks using Apache Spark on a cloud platform.

The main goal was to study how changing the number of data partitions affects execution time and performance.

We also calculated speedup and efficiency to compare the results.

## 2. Cloud Environment

The experiments were performed using Databricks Free Edition.

The environment used in the experiments was:

| Component | Details |
|---|---|
| Cloud Platform | Databricks Free Edition |
| Compute Type | Serverless Compute |
| Processing Framework | Apache Spark |
| Spark Version | 4.2.0 |
| Programming Language | Python |
| Cloud Storage | Unity Catalog Volume |
| Cost | $0 |

Databricks Free Edition does not allow us to directly select the number of worker nodes in the available serverless environment.

For this reason, we used 1, 2, 4, and 8 Spark partitions as an alternative configuration for the performance experiments.

The number of partitions is not the same as the number of worker nodes.

## 3. Dataset

We used the NYC Yellow Taxi Trip Records dataset for January 2024.

The same dataset was used in all experiments.

| Property | Value |
|---|---|
| Dataset | NYC Yellow Taxi Trip Records |
| Period | January 2024 |
| File Format | Parquet |
| Number of Rows | 2,964,624 |
| Number of Columns | 19 |
| File Size | Approximately 47.65 MiB |

The dataset was uploaded to cloud storage and loaded using Spark.

Cloud dataset path:

`/Volumes/workspace/default/datasets/yellow_tripdata_2024-01.parquet`

## 4. Selected Analytics Tasks

We selected two tasks from the analytics modules implemented in the project.

### 4.1 Linear Regression

Linear Regression was used to study the relationship between trip distance and fare amount.

The selected columns were:

- Feature: `trip_distance`
- Label: `fare_amount`

The model was evaluated using RMSE and R².

Implementation file:

`data_processing/linear_regression.py`

### 4.2 Time Aggregation

Time Aggregation was used to group taxi trips by day.

The selected columns were:

- Time column: `tpep_pickup_datetime`
- Fare column: `fare_amount`
- Distance column: `trip_distance`
- Aggregation interval: `day`

The operation calculates:

- Number of trips.
- Total fare amount.
- Average fare amount.
- Average trip distance.

Implementation file:

`data_processing/time_aggregation.py`

## 5. Experiment Methodology

The experiments were performed using the following steps:

1. Load the dataset from cloud storage.
2. Import the implemented analytics functions.
3. Perform a warm-up execution.
4. Change the number of partitions.
5. Execute the selected analytics task.
6. Measure the execution time.
7. Repeat the experiment three times.
8. Calculate the average and median execution times.
9. Calculate speedup and partition efficiency.
10. Compare and save the results.

Python's `time.perf_counter()` function was used to measure execution time.

The same dataset and selected analytics parameters were used for all configurations.

| Configuration | Partitions | Repetitions per Task |
|---|---:|---:|
| Configuration 1 | 1 | 3 |
| Configuration 2 | 2 | 3 |
| Configuration 3 | 4 | 3 |
| Configuration 4 | 8 | 3 |

A total of 24 measured executions were performed, excluding warm-up executions.

## 6. Performance Metrics

### 6.1 Average Execution Time

The average execution time was calculated using the three measured execution times.

Average Time = (Run 1 + Run 2 + Run 3) / 3

### 6.2 Median Execution Time

The median is the middle value of the three execution times after sorting them.

### 6.3 Speedup

Speedup shows how much faster or slower a configuration is compared with the baseline configuration.

Speedup = T1 / Tn

Where:

- T1 is the average execution time using one partition.
- Tn is the average execution time using n partitions.

### 6.4 Partition Efficiency

Partition efficiency was calculated using the following formula:

Partition Efficiency (%) = (Speedup / Number of Partitions) × 100

This metric is based on the number of partitions and does not represent actual worker-node efficiency.

### 6.5 Time Reduction

Time reduction shows the percentage of execution time saved compared with the baseline.

Time Reduction (%) = ((T1 - Tn) / T1) × 100

A negative value means that the execution time increased.

## 7. Experimental Results

### 7.1 Linear Regression Results

| Partitions | Run 1 (s) | Run 2 (s) | Run 3 (s) | Average (s) | Median (s) |
|---:|---:|---:|---:|---:|---:|
| 1 | 23.1601 | 23.0208 | 23.1085 | 23.0965 | 23.1085 |
| 2 | 7.7296 | 7.3613 | 7.3989 | 7.4966 | 7.3989 |
| 4 | 5.8655 | 5.8205 | 6.0899 | 5.9253 | 5.8655 |
| 8 | 5.2320 | 4.9762 | 5.0832 | 5.0971 | 5.0832 |

#### Performance Comparison

| Partitions | Average Time (s) | Speedup | Partition Efficiency (%) | Time Reduction (%) |
|---:|---:|---:|---:|---:|
| 1 | 23.0965 | 1.0000 | 100.00 | 0.00 |
| 2 | 7.4966 | 3.0809 | 154.05 | 67.54 |
| 4 | 5.9253 | 3.8979 | 97.45 | 74.35 |
| 8 | 5.0971 | 4.5313 | 56.64 | 77.93 |

### 7.2 Time Aggregation Results

| Partitions | Run 1 (s) | Run 2 (s) | Run 3 (s) | Average (s) | Median (s) |
|---:|---:|---:|---:|---:|---:|
| 1 | 0.8641 | 0.8368 | 0.8446 | 0.8485 | 0.8446 |
| 2 | 1.0666 | 1.0610 | 1.0255 | 1.0510 | 1.0610 |
| 4 | 1.0145 | 1.0148 | 1.0702 | 1.0332 | 1.0148 |
| 8 | 1.0050 | 0.9995 | 0.9931 | 0.9992 | 0.9995 |

#### Performance Comparison

| Partitions | Average Time (s) | Speedup | Partition Efficiency (%) | Time Reduction (%) |
|---:|---:|---:|---:|---:|
| 1 | 0.8485 | 1.0000 | 100.00 | 0.00 |
| 2 | 1.0510 | 0.8073 | 40.36 | -23.87 |
| 4 | 1.0332 | 0.8213 | 20.53 | -21.77 |
| 8 | 0.9992 | 0.8492 | 10.61 | -17.76 |

The displayed values were rounded for readability.

## 8. Performance Charts

Three charts were created in Databricks to compare the performance of both tasks.

### 8.1 Average Execution Time

This chart shows the relationship between the number of partitions and the average execution time.

### 8.2 Speedup

This chart compares the speedup of both tasks using one partition as the baseline.

### 8.3 Partition Efficiency

This chart shows how partition efficiency changes when the number of partitions increases.

The charts were saved in the Databricks notebook.

## 9. Results Analysis

### 9.1 Linear Regression

The results show that increasing the number of partitions improved the execution time of Linear Regression in our experiments.

The average execution time decreased from 23.0965 seconds using one partition to 5.0971 seconds using eight partitions.

The highest measured speedup was approximately 4.53, and the execution time was reduced by approximately 77.93%.

Eight partitions provided the lowest execution time among the tested configurations.

The calculated partition efficiency exceeded 100% when using two partitions. This does not mean that the actual worker efficiency exceeded 100%. Other factors in the cloud environment may have affected the execution time.

The RMSE and R² values also changed slightly between configurations. The R² values were close to zero, which indicates that trip distance alone was not enough to predict fare amount accurately using this model.

### 9.2 Time Aggregation

The results of Time Aggregation were different from Linear Regression.

The lowest average execution time was 0.8485 seconds using one partition.

Increasing the number of partitions did not improve execution time in this experiment.

One possible reason is the additional work required to distribute and organize the data.

The operation returned 35 daily periods with a total of 2,964,624 trips.

### 9.3 General Comparison

Linear Regression benefited from increasing the number of partitions in our experiments, while Time Aggregation did not.

This shows that increasing the number of partitions does not always improve performance.

The results depend on the type of operation, the data, and the execution environment.

## 10. Experimental Limitations

The following limitations were identified during the experiments:

- Databricks Free Edition does not provide direct control over the number of worker nodes in the available serverless environment.
- We used Spark partitions instead of changing the actual cluster size.
- The cloud platform manages computing resources automatically.
- Caching and cloud resource availability may affect execution time.
- The Linear Regression evaluation results varied between partition configurations.

Therefore, these results describe the effect of changing data partitions in the available cloud environment. They do not directly measure scalability across different numbers of physical worker nodes.

## 11. Cloud Storage and Result Validation

The performance results were exported as a CSV file and uploaded to cloud storage.

File name:

`performance_benchmark_results.csv`

Cloud storage path:

`/Volumes/workspace/default/datasets/benchmark_results/performance_benchmark_results.csv`

The file was loaded again using Spark to verify that it was accessible.

| Validation | Result |
|---|---|
| Cloud Storage Read | PASS |
| Number of Rows | 8 |
| Number of Columns | 10 |
| Result File Structure | PASS |

A local copy of the CSV file is also available in the project repository:

[Performance Benchmark Results](performance_evidence/performance_benchmark_results.csv)

## 12. Conclusion

In this mission, we evaluated the performance of Linear Regression and Time Aggregation using Apache Spark on Databricks.

We performed 24 measured executions using four different partition configurations.

Linear Regression achieved its lowest execution time using eight partitions, while Time Aggregation achieved its lowest execution time using one partition.

The experiments helped us understand that increasing the number of partitions can improve performance for some tasks, but not for all tasks.

The results were presented using tables and charts and saved in cloud storage.

Although we could not directly change the number of worker nodes, we were able to perform real cloud-based performance experiments within the limitations of the free platform.

## 13. References

- Apache Spark Documentation: https://spark.apache.org/docs/latest/
- Databricks Documentation: https://docs.databricks.com/
- NYC Taxi and Limousine Commission Trip Record Data: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page


# Time Aggregation Module

## 1. Overview

The Time Aggregation module is part of the
Cloud-Based Parallel Data Processing Service.

It uses Apache Spark to group trip records into
different time periods and calculate statistical
metrics for each period.

The module supports three aggregation intervals:

- Hourly aggregation
- Daily aggregation
- Monthly aggregation

## 2. Objectives

- Perform time-based data analysis.
- Process large datasets using Apache Spark.
- Calculate statistical metrics for each time period.
- Provide a reusable time aggregation module.
- Support future cloud application integration.

## 3. Project Files

- data_processing/time_aggregation.py
- tests/test_time_aggregation.py
- docs/time_aggregation.md

## 4. Development Environment

| Component | Version |
|---|---|
| Python | 3.11.9 |
| PySpark | 3.5.7 |
| Java | JDK 17 |
| Operating System | Windows 10 |
| Spark Master | local[2] |

No additional dependencies were required.

## 5. Dataset

The module was tested using the NYC Yellow Taxi
Trip Records dataset for January 2024.

| Property | Value |
|---|---|
| File Format | Parquet |
| File Size | 49.96 MB |
| Number of Records | 2,964,624 |
| Number of Columns | 19 |

Dataset path:

`data/raw/yellow_tripdata_2024-01.parquet`

## 6. Required Columns

The following columns are used for time aggregation:

| Column | Purpose |
|---|---|
| tpep_pickup_datetime | Trip pickup timestamp |
| fare_amount | Trip fare amount |
| trip_distance | Trip distance |

## 7. Aggregation Intervals

### 7.1 Hourly Aggregation

Groups trip records according to their pickup hour.

### 7.2 Daily Aggregation

Groups trip records according to their pickup date.

### 7.3 Monthly Aggregation

Groups trip records according to their pickup month.

## 8. Aggregation Metrics

The module calculates four statistical metrics
for each time period.

| Output Column | Description |
|---|---|
| time_period | Aggregated time period |
| trip_count | Number of trips |
| total_fare | Sum of trip fares |
| avg_fare | Average trip fare |
| avg_distance | Average trip distance |

## 9. Processing Workflow

1. Load the input dataset.
2. Validate the required columns.
3. Prepare the required data.
4. Handle missing values.
5. Select the aggregation interval.
6. Group records by time period.
7. Calculate aggregation metrics.
8. Return the aggregated results.


## 10. Module Interface

### 10.1 Main Function

```python
def run_time_aggregation(
    df: DataFrame,
    time_col: str,
    fare_col: str,
    distance_col: str,
    interval: str = "day"
) -> DataFrame:
```

### 10.2 Parameters

| Parameter | Type | Description |
|---|---|---|
| df | DataFrame | Input Spark DataFrame |
| time_col | str | Timestamp column name |
| fare_col | str | Fare amount column name |
| distance_col | str | Trip distance column name |
| interval | str | Aggregation interval: hour, day, or month |

The default aggregation interval is `day`.

### 10.3 Return Value

Returns a Spark DataFrame containing:

- time_period
- trip_count
- total_fare
- avg_fare
- avg_distance

### 10.4 Usage Example

```python
from data_processing.time_aggregation import run_time_aggregation

result = run_time_aggregation(
    df=df,
    time_col="tpep_pickup_datetime",
    fare_col="fare_amount",
    distance_col="trip_distance",
    interval="day"
)

result.show()
```


## 11. Testing and Validation

Test file:

`tests/test_time_aggregation.py`

Execution command:

```cmd
python -m tests.test_time_aggregation
```

### Test Results

| Test ID | Description | Status |
|---|---|---|
| TA01 | Data Preparation | PASSED |
| TA02 | Hourly Aggregation | PASSED |
| TA03 | Daily Aggregation | PASSED |
| TA04 | Monthly Aggregation | PASSED |
| TA05 | Missing Values Handling | PASSED |
| TA06 | Invalid Interval Handling | PASSED |
| TA07 | Missing Column Handling | PASSED |
| TA08 | Real Dataset Aggregation | PASSED |

Total Tests: 8

Passed Tests: 8

Failed Tests: 0

Success Rate: 100%

## 12. Real Dataset Results

### 12.1 Data Preparation Results

| Metric | Value |
|---|---:|
| Original Records | 2,964,624 |
| Valid Records | 2,964,624 |
| Excluded Records | 0 |
| Record Retention | 100% |

All records satisfied the preparation conditions
used by the Time Aggregation module.

This does not mean that the dataset is free
from all data quality issues.

### 12.2 Aggregation Results

| Interval | Time Periods | Total Trips |
|---|---:|---:|
| Hour | 749 | 2,964,624 |
| Day | 35 | 2,964,624 |
| Month | 5 | 2,964,624 |

The total number of trips remained consistent
across all three aggregation intervals.

### 12.3 Monthly Distribution

| Month | Trip Count |
|---|---:|
| December 2002 | 2 |
| January 2009 | 3 |
| December 2023 | 10 |
| January 2024 | 2,964,606 |
| February 2024 | 3 |
| Total | 2,964,624 |

### 12.4 January 2024 Results

| Metric | Value |
|---|---:|
| Trip Count | 2,964,606 |
| Total Fare | 53,881,922.66 |
| Average Fare | 18.175070 |
| Average Distance | 3.652170 |

Numerical results are rounded for readability.

## 13. Data Quality Observation

Although the dataset represents January 2024,
18 records contain pickup timestamps outside
the expected month.

These records represent approximately
0.000607% of the complete dataset.

The cause of these unexpected timestamps
has not been verified.

The records were retained because the module
performs general time-based aggregation
rather than dataset-specific date filtering.

A date-range filter can be applied separately
when analysis is restricted to a specific period.

## 14. Spark UI Performance Monitoring

Application Name:

`TimeAggregationTest`

Spark Version:

`3.5.7`

### 14.1 Jobs

| Metric | Value |
|---|---|
| Completed Jobs | 39 |
| Scheduling Mode | FIFO |

### 14.2 Stages

| Metric | Value |
|---|---:|
| Completed Stages | 39 |
| Skipped Stages | 31 |

Skipped stages do not represent execution failures.

### 14.3 Executors

| Metric | Value |
|---|---|
| Active Executors | 1 |
| Dead Executors | 0 |
| Cores | 2 |
| Completed Tasks | 52 |
| Failed Tasks | 0 |
| Total Tasks | 52 |
| Storage Memory Used | 2 MiB |
| Storage Memory Capacity | 434.4 MiB |
| Disk Used | 0 B |
| Input | 134.7 MiB |
| Shuffle Read | 274.5 KiB |
| Shuffle Write | 196.9 KiB |
| Total Task Time | 3.9 min |
| Garbage Collection Time | 0.5 sec |

### 14.4 Performance Observations

- All 52 Spark tasks completed successfully.
- No failed tasks were recorded.
- Shuffle data volume was relatively small
  compared with the reported input volume.
- Partial aggregation can reduce the amount
  of intermediate data transferred by Spark.
- Garbage collection time was low during
  this test execution.

Total Task Time represents cumulative task
execution time rather than actual elapsed
application execution time.

Storage Memory represents Spark storage usage
rather than total application memory consumption.

## 15. Execution Warnings

The following warnings appeared during
local execution:

- Windows charset cp720 warning.
- Missing winutils.exe warning.
- Native Hadoop library warning.

These warnings did not prevent successful
execution of the module or its tests.

## 16. Project Integration

The Time Aggregation module is located inside
the shared data_processing package.

It is designed to support integration with:

- Spark Session Module
- Data Loader Module
- Data Preprocessing Module
- Cloud Application
- Result Visualization

The module can provide aggregated results
for future application-level visualization.

Final cloud application integration
has not yet been tested.

## 17. Limitations

- Testing was performed in a local environment.
- Databricks cloud execution remains pending.
- Distributed scalability has not been evaluated.
- Unexpected timestamps are not automatically
  excluded using a dataset-specific date range.
- The recorded performance metrics do not
  represent a controlled scalability benchmark.

## 18. Current Status

| Task | Status |
|---|---|
| Module Implementation | COMPLETED |
| Local Testing | PASSED |
| Real Dataset Testing | PASSED |
| Spark UI Monitoring | COMPLETED |
| Documentation | COMPLETED |
| GitHub Update | PENDING |
| Cloud Execution Testing | PENDING |
| Distributed Scalability Testing | PENDING |

## 19. Cost

Additional Cost: 0 USD

## 20. Conclusion

The Time Aggregation module was successfully
implemented and tested using Apache Spark.

The module supports hourly, daily, and monthly
aggregation and calculates four statistical
metrics for each time period.

All eight validation tests passed successfully,
including processing the complete real dataset
containing 2,964,624 records.

The module is ready for GitHub synchronization
and subsequent cloud integration testing.

---

Project: Cloud-Based Parallel Data Processing Service

Mission: 9 - Time Aggregation

Responsible: Darin

Department: Data Processing & Analytics

Date: 14/12/2026

Status: Local Implementation and Testing Completed

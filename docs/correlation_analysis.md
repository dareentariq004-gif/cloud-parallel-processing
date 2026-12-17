# Correlation Analysis

## 1. Overview

**Project:** Cloud-Based Parallel Data Processing Service

**Department:** Data Processing & Analytics

**Prepared by:** Darin

**Mission:** 10 — Correlation Analysis

**Date:** 17/12/2026

**Status:** Local Implementation and Testing Completed

## 2. Objective

The objective of this module is to measure the strength and direction of the linear relationship between two numerical columns using Apache Spark.

Correlation Analysis represents the fourth analytical task selected for the project.

The module is reusable and allows users to select different numerical columns from an uploaded dataset.

## 3. Technologies

| Technology | Version |
|---|---|
| Python | 3.11.9 |
| Apache Spark | 3.5.7 |
| PySpark | 3.5.7 |
| Java | 17.0.19 |
| Scala | 2.12.18 |
| Operating System | Windows 10 |

No additional dependencies were required.

## 4. Pearson Correlation

The module uses the Pearson correlation coefficient to measure linear relationships between numerical variables.

The coefficient ranges from -1 to +1.

| Coefficient | Interpretation |
|---|---|
| +1 | Perfect positive linear correlation |
| Close to +1 | Strong positive linear correlation |
| Close to 0 | Weak or no linear correlation |
| Close to -1 | Strong negative linear correlation |
| -1 | Perfect negative linear correlation |

Correlation does not imply causation.

A coefficient close to zero does not necessarily indicate the absence of a nonlinear relationship.

## 5. Dataset Information

| Property | Value |
|---|---|
| Dataset | NYC Yellow Taxi Trip Records |
| Period | January 2024 |
| Format | Parquet |
| Original Records | 2,964,624 |
| Original Columns | 19 |

Dataset path:

`data/raw/yellow_tripdata_2024-01.parquet`

## 6. Selected Columns

The following numerical columns were selected for the real dataset test.

| Column | Data Type | Description |
|---|---|---|
| trip_distance | Double | Trip distance |
| fare_amount | Double | Trip fare |

These columns were selected because their relationship is relevant to taxi trip analysis.

The module is not restricted to these columns.

## 7. Data Preparation

Before calculating the correlation coefficient, the module performs the following operations:

- Validates that two different columns are selected.
- Checks that both columns exist.
- Validates that both columns have numerical data types.
- Selects the required columns.
- Removes records containing NULL or NaN values in the selected columns.

The original DataFrame remains unchanged.

## 8. Processing Workflow

1. Receive the Spark DataFrame and selected column names.
2. Validate the selected columns.
3. Prepare the numerical data.
4. Check that at least two valid records are available.
5. Calculate the Pearson correlation coefficient.
6. Validate the calculated coefficient.
7. Return the analysis results.

The correlation calculation uses the built-in Spark DataFrame statistics API.

## 9. Module Functions

### 9.1 prepare_correlation_data()

Signature:

`prepare_correlation_data(df: DataFrame, column1: str, column2: str) -> DataFrame`

Responsibilities:

- Validate column names.
- Validate numerical data types.
- Select the required columns.
- Remove missing values.

Returns a prepared Spark DataFrame.

### 9.2 calculate_correlation()

Signature:

`calculate_correlation(df: DataFrame, column1: str, column2: str) -> float`

Responsibilities:

- Validate the number of available records.
- Calculate the Pearson correlation coefficient.
- Reject undefined or non-finite correlation results.

Returns the correlation coefficient as a Python float.

### 9.3 run_correlation_analysis()

Signature:

`run_correlation_analysis(df: DataFrame, column1: str, column2: str) -> dict`

Responsibilities:

- Execute data preparation.
- Execute correlation calculation.
- Return structured analysis results.

This function is the official integration interface for the application.

## 10. Application Integration

### 10.1 Module Location

`data_processing/correlation_analysis.py`

### 10.2 Official Function

`run_correlation_analysis(df, column1, column2)`

### 10.3 Input Parameters

| Parameter | Type | Description |
|---|---|---|
| df | DataFrame | Input Spark DataFrame |
| column1 | str | First numerical column |
| column2 | str | Second numerical column |

### 10.4 Output Structure

| Key | Type | Description |
|---|---|---|
| column1 | str | First selected column |
| column2 | str | Second selected column |
| correlation | float | Pearson correlation coefficient |

### 10.5 Usage Example

    from data_processing.correlation_analysis import run_correlation_analysis

    result = run_correlation_analysis(
        df=df,
        column1="trip_distance",
        column2="fare_amount"
    )

    print(result)

The application can use the returned dictionary to display the selected columns and correlation coefficient.

Cloud storage and application-level result persistence are handled separately by the cloud and application components.

## 11. Error Handling

| Condition | Expected Behavior |
|---|---|
| Missing column | ValueError |
| Non-numeric column | ValueError |
| Same column selected twice | ValueError |
| Fewer than two valid records | ValueError |
| Undefined correlation result | ValueError |
| Non-finite correlation result | ValueError |

Constant-column handling was successfully validated in the local Spark environment.

## 12. Testing and Validation

Test file:

`tests/test_correlation_analysis.py`

Execution command:

`python -m tests.test_correlation_analysis`

### 12.1 Test Results

| Test ID | Description | Status |
|---|---|---|
| CA01 | Positive Correlation | PASSED |
| CA02 | Negative Correlation | PASSED |
| CA03 | No Linear Correlation | PASSED |
| CA04 | Missing Values Handling | PASSED |
| CA05 | Invalid Column | PASSED |
| CA06 | Non-Numeric Column | PASSED |
| CA07 | Same Column | PASSED |
| CA08 | Insufficient Records | PASSED |
| CA09 | Constant Column | PASSED |
| CA10 | Real Dataset Analysis | PASSED |

### 12.2 Testing Summary

| Metric | Result |
|---|---|
| Total Tests | 10 |
| Passed Tests | 10 |
| Failed Tests | 0 |
| Success Rate | 100% |

All local tests passed successfully.

## 13. Real Dataset Results

| Property | Result |
|---|---|
| First Column | trip_distance |
| Second Column | fare_amount |
| Pearson Correlation | 0.016064980070449545 |
| Interpretation | Very Weak Positive Linear Correlation |

The calculated coefficient indicates a very weak positive linear relationship between trip distance and fare amount in the analyzed data.

Possible explanations include unusual records, outliers, and the influence of other variables on trip fares.

These explanations have not been independently verified.

A weak correlation does not indicate an implementation failure.

The exact number of valid records remaining after missing-value removal was not recorded during this test.

## 14. Spark UI Monitoring

### 14.1 Application Information

| Property | Value |
|---|---|
| Application Name | CorrelationAnalysisTest |
| Spark Version | 3.5.7 |
| Execution Mode | local[2] |
| Scheduling Mode | FIFO |

### 14.2 Jobs and Stages

| Metric | Result |
|---|---:|
| Completed Jobs | 25 |
| Completed Stages | 25 |
| Skipped Stages | 12 |
| Completed Tasks | 37 |
| Failed Tasks | 0 |

### 14.3 Executor Information

| Metric | Result |
|---|---|
| Active Executors | 1 |
| Dead Executors | 0 |
| Cores | 2 |
| Active Tasks | 0 |
| RDD Blocks | 0 |
| Storage Memory Used | 589.6 KiB |
| Storage Memory Capacity | 434.4 MiB |
| Disk Used | 0 B |

### 14.4 Processing Metrics

| Metric | Result |
|---|---|
| Input | 14.1 MiB |
| Shuffle Read | 1.6 KiB |
| Shuffle Write | 1.6 KiB |
| Cumulative Task Time | 1.6 min |
| Garbage Collection Time | 0.2 s |

### 14.5 Monitoring Observations

The Spark UI showed successful execution of correlation calculations, record counting, and Parquet loading.

No failed Spark tasks were recorded.

The observed shuffle volume was relatively small during this test session.

The reported storage memory does not represent the total memory consumption of the Spark application.

The cumulative task time does not represent the actual elapsed execution time of the correlation operation.

These measurements describe the complete local testing session and are not formal scalability benchmark results.

## 15. Execution Warnings

The following non-blocking warnings appeared during local execution:

- Windows character encoding warning related to cp720.
- Missing winutils.exe warning.
- Native Hadoop library warning.

These warnings did not prevent successful execution or testing.

## 16. Created Files

| File | Purpose |
|---|---|
| data_processing/correlation_analysis.py | Correlation analysis implementation |
| tests/test_correlation_analysis.py | Testing and validation |
| docs/correlation_analysis.md | Technical documentation |

## 17. Limitations

- The module calculates Pearson linear correlation only.
- The module analyzes two numerical columns per operation.
- Correlation matrices and heatmaps are not implemented.
- Advanced outlier detection and treatment are not implemented.
- The record-count validation introduces an additional Spark action.
- Local execution does not demonstrate distributed cloud scalability.
- Cloud compatibility testing remains pending.
- Application integration and cloud output persistence remain pending.

## 18. Conclusion

The Correlation Analysis module was successfully implemented and validated using Apache Spark.

All ten local tests passed, including tests using synthetic data and the selected real-world dataset.

The module provides a reusable interface for calculating the Pearson correlation coefficient between two numerical columns.

The implementation is ready for cloud compatibility testing and application integration.

**Local Implementation:** COMPLETED

**Local Testing:** COMPLETED

**Spark UI Monitoring:** COMPLETED

**Cloud Testing:** PENDING

**Final Application Integration:** PENDING

**Additional Cost:** 0 USD
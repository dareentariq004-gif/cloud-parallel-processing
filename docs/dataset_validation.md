# Dataset Validation

## 1. General Information

- Project: Cloud-Based Parallel Data Processing Service
- Department: Data Processing & Analytics
- Prepared by: Darin
- Date: 07/12/2026
- Status: All Validation Tests Passed

## 2. Objective

The objective of dataset validation is to identify data quality issues before preprocessing and analytical operations, while preserving the original dataset.

## 3. Dataset Information

| Property | Value |
|---|---|
| Dataset | NYC Yellow Taxi Trip Records |
| Period | January 2024 |
| File | yellow_tripdata_2024-01.parquet |
| Format | Parquet |
| Total Records | 2,964,624 |
| Total Columns | 19 |
| Initial Partitions | 8 |

## 4. Technical Environment

- Python 3.11.9
- Apache Spark 3.5.7
- PySpark 3.5.7
- Java JDK 17
- Spark Master: local[*]
- Visual Studio Code

## 5. Validation Results

| ID | Validation Test | Status |
|---|---|---|
| V01 | Missing Values | PASS |
| V02 | NaN Values | PASS |
| V03 | Duplicate Records | PASS |
| V04 | Negative Values | PASS |
| V05 | Zero Values | PASS |
| V06 | Invalid Trip Duration | PASS |
| V07 | Date Range Validation | PASS |
| V08 | Dataset Integrity | PASS |

## 6. Missing Values

Five columns contain NULL values.

| Column | NULL Count | Percentage |
|---|---:|---:|
| passenger_count | 140,162 | 4.7278% |
| RatecodeID | 140,162 | 4.7278% |
| store_and_fwd_flag | 140,162 | 4.7278% |
| congestion_surcharge | 140,162 | 4.7278% |
| Airport_fee | 140,162 | 4.7278% |

Total NULL values: 700,810.

## 7. NaN Values and Duplicate Records

- Floating-point columns checked: 10
- Total NaN values: 0
- Total records: 2,964,624
- Distinct records: 2,964,624
- Duplicate records: 0
- Duplicate rate: 0.0000%

## 8. Negative and Zero Values

- Total negative values: 196,319
- Total zero values: 7,823,167
- Numeric columns checked: 16

These totals represent individual cell values rather than unique affected records.

Negative and zero values require domain-specific evaluation before preprocessing. Some may represent valid transactions or legitimate zero charges.

## 9. Trip Duration Validation

| Condition | Count |
|---|---:|
| NULL Duration | 0 |
| Negative Duration | 56 |
| Zero Duration | 814 |
| Positive Duration | 2,963,754 |
| Duration Over 24 Hours | 16 |

Duration statistics:

- Minimum: -814 seconds
- Maximum: 567,324 seconds
- Average: 936.777 seconds

The trips exceeding 24 hours are included in the positive-duration category.

Trip duration was calculated using the Spark SQL timestampdiff function to support TIMESTAMP_NTZ columns.

## 10. Date Range Validation

| Pickup Month | Records |
|---|---:|
| 2002-12 | 2 |
| 2009-01 | 3 |
| 2023-12 | 10 |
| 2024-01 | 2,964,606 |
| 2024-02 | 3 |

- Records outside January 2024: 18
- NULL pickup timestamps: 0
- NULL dropoff timestamps: 0

Records outside the expected period require further evaluation during preprocessing.

## 11. Dataset Integrity

The following integrity checks passed:

- Record count unchanged.
- Schema unchanged.
- Columns unchanged.
- Partitions unchanged.
- Original file unchanged.

Initial record count: 2,964,624.

Final record count: 2,964,624.

Initial and final partition counts: 8.

Initial and final SHA-256 hashes:

`c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510`

The matching hashes confirm that no change to the original file was detected during validation.

## 12. Spark UI Verification

| Metric | Result |
|---|---:|
| Completed Jobs | 21 |
| Completed Stages | 21 |
| Skipped Stages | 13 |
| Completed Tasks | 92 |
| Failed Tasks | 0 |
| Task Success Rate | 100% |
| Active Executors | 1 |
| Local Execution Cores | 8 |
| Input | 192.4 MiB |
| Shuffle Read | 154.5 MiB |
| Shuffle Write | 154.5 MiB |
| Total Task Time | 2.4 minutes |
| Garbage Collection Time | 0.3 seconds |
| Storage Memory Used | 1 MiB |
| Disk Used | 0 B |

## 13. Technical Warnings

The following non-blocking warnings were observed:

- SparkStringUtils execution plan truncation.
- RowBasedKeyValueBatch memory spill warnings.

Neither warning prevented successful validation.

## 14. Limitations

- Validation was performed in Spark Local Mode.
- Multi-node distributed execution has not been verified.
- Successful validation does not mean that the dataset is free of quality issues.
- No cleaning or imputation operations were performed.
- Performance scalability has not yet been evaluated.
- Spark UI task time is cumulative and does not represent total wall-clock execution time.

## 15. Conclusion

All eight dataset validation tests were executed successfully.

The dataset contains missing values, negative values, zero values, abnormal trip durations, and records outside the expected date range.

The original dataset remained unchanged throughout validation.

The identified quality issues will inform subsequent data preprocessing and analytical operations.

**Final Validation Execution Status: PASS (8/8)**
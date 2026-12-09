
# Data Preprocessing

## 1. Objective

The objective of this module is to clean the dataset
before performing data analysis and machine learning.

Two preprocessing operations were implemented using PySpark.

## 2. Module Information

- Module: data_processing/data_preprocessor.py
- Test file: tests/test_data_preprocessor.py
- Python version: 3.11.9
- PySpark version: 3.5.7
- Execution mode: local[2]
- Test date: 09/12/2026

## 3. Preprocessing Operations

| Operation | PySpark Function | Description |
|---|---|---|
| Handling Missing Values | dropna() | Removes rows containing NULL or NaN values |
| Removing Duplicates | dropDuplicates() | Removes identical records |

## 4. Function Interfaces

| Function | Return Type |
|---|---|
| handle_missing_values(df, columns=None) | DataFrame |
| remove_duplicates(df) | DataFrame |
| preprocess_data(df, columns=None) | DataFrame |

### Parameters

- df: The input Spark DataFrame.
- columns: Optional list of columns to check for missing values.
- If columns is None, all columns are checked.

The preprocess_data() function performs both operations
and returns a cleaned DataFrame.

## 5. Usage Example

```python
from data_processing.data_preprocessor import preprocess_data
from data_processing.data_profiler import profile_data

cleaned_df = preprocess_data(df)

report = profile_data(cleaned_df)

print(report)
```

The original DataFrame and source file are not modified.

## 6. Testing Results

### Small Dataset

| Test | Expected Rows | Actual Rows | Status |
|---|---:|---:|---|
| Original Dataset | 6 | 6 | PASS |
| Handling Missing Values | 4 | 4 | PASS |
| Removing Duplicates | 5 | 5 | PASS |
| Combined Preprocessing | 3 | 3 | PASS |

### Real Dataset

Dataset: NYC Yellow Taxi - January 2024.

File: yellow_tripdata_2024-01.parquet

| Metric | Before | After |
|---|---:|---:|
| Row Count | 2964624 | 2824462 |
| Column Count | 19 | 19 |
| Columns with Missing Values | 5 | 0 |
| Total Missing Values | 700810 | 0 |
| Duplicate Records | Not measured | 0 |

- Removed rows: 140162
- Removed percentage: 4.73%
- Retained percentage: 95.27%

All local tests passed.

## 7. Data Profile After Preprocessing

The existing profile_data() function was reused
to generate a summary of the cleaned dataset.

| Metric | Before | After |
|---|---:|---:|
| Mean Passenger Count | 1.34 | 1.34 |
| Mean Trip Distance | 3.65 | 3.25 |
| Mean Fare Amount | 18.18 | 18.08 |
| Mean Tip Amount | 3.34 | 3.42 |
| Mean Total Amount | 26.80 | 26.85 |

Mean values are rounded to two decimal places.

## 8. Spark UI Results

| Metric | Result |
|---|---|
| Application Name | DataPreprocessorTest |
| Completed Jobs | 29 |
| Completed Stages | 29 |
| Skipped Stages | 22 |
| Active Executors | 1 (Driver) |
| Cores | 2 |
| Completed Tasks | 47 |
| Failed Tasks | 0 |
| Input Data | 190.6 MiB |
| Shuffle Read | 593.6 MiB |
| Shuffle Write | 593.6 MiB |
| Storage Memory | 1.2 MiB / 434.4 MiB |
| Disk Used | 0 B |
| Cumulative Task Time | 5.0 min |
| Garbage Collection Time | 1 s |

## 9. Observations

Removing duplicate records requires Spark to redistribute
data between partitions using Shuffle.

Multiple actions during testing caused some preprocessing
operations to be executed again.

The cumulative task time is not the actual elapsed
execution time.

## 10. Application Integration

The application can use the following functions:

- handle_missing_values(df, columns=None)
- remove_duplicates(df)
- preprocess_data(df, columns=None)

The cleaned DataFrame can be passed to profile_data()
to generate a summary after preprocessing.

Displaying and saving the results through the cloud
application will be handled during integration.

## 11. Limitations

- Testing was performed locally.
- Removing missing values may remove useful records.
- The optional columns parameter has not been tested yet.
- Removed rows were not counted separately for each operation.
- Other data quality problems were not addressed.
- The cleaned dataset has not been saved to a separate file.
- Cloud execution and integration are pending.

## 12. Status

Implementation: Completed.
Local testing: Passed.
Cloud integration: Pending.
Financial cost: 0 USD.

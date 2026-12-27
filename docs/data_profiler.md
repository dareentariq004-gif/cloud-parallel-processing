
# Data Profiling

## 1. Objective

The objective of this module is to calculate five useful data
measures using PySpark before data preprocessing and analysis.

## 2. Module Information

- Module: data_processing/data_profiler.py
- Test file: tests/test_data_profiler.py
- Python version: 3.11.9
- PySpark version: 3.5.7
- Execution mode: local[2]
- Test date: 09/12/2026

## 3. Profiling Metrics

| Metric | Description |
|---|---|
| Row Count | Total number of rows |
| Column Count | Total number of columns |
| Data Types | Data type of each column |
| Missing Values | Number of NULL and NaN values |
| Mean Values | Average of numerical columns |

## 4. Function Interfaces

All functions receive a Spark DataFrame named df.

| Function | Return Type |
|---|---|
| get_row_count(df) | int |
| get_column_count(df) | int |
| get_data_types(df) | dict |
| get_missing_values(df) | dict |
| get_mean_values(df) | dict |
| profile_data(df) | dict |

The profile_data() function combines the five metrics
into one Python dictionary.

## 5. Usage Example

```python
from data_processing.data_profiler import profile_data

report = profile_data(df)
print(report)
```

The input df must be a Spark DataFrame.

## 6. Testing

The module was tested using a small dataset and the
NYC Yellow Taxi dataset for January 2024.

### Small Dataset Results

| Metric | Status |
|---|---|
| Row Count | PASS |
| Column Count | PASS |
| Data Types | PASS |
| Missing Values | PASS |
| Mean Values | PASS |

### Real Dataset Results

- Dataset: yellow_tripdata_2024-01.parquet
- Total rows: 2,964,624
- Total columns: 19
- Columns with missing values: 5

| Column | Missing Values |
|---|---:|
| passenger_count | 140162 |
| RatecodeID | 140162 |
| store_and_fwd_flag | 140162 |
| congestion_surcharge | 140162 |
| Airport_fee | 140162 |

All other columns have zero missing values.

### Mean Values

| Column | Mean (Rounded) |
|---|---:|
| passenger_count | 1.34 |
| trip_distance | 3.65 |
| fare_amount | 18.18 |
| tip_amount | 3.34 |
| total_amount | 26.80 |

The real dataset test verified the row and column counts
and displayed the remaining profiling results.

## 7. Spark UI Results

| Metric | Result |
|---|---|
| Application Name | DataProfilerTest |
| Completed Jobs | 15 |
| Completed Stages | 15 |
| Skipped Stages | 6 |
| Active Executors | 1 (Driver) |
| Cores | 2 |
| Completed Tasks | 21 |
| Failed Tasks | 0 |
| Input Data | 70.7 MiB |
| Shuffle Read | 1 KiB |
| Shuffle Write | 1 KiB |
| Storage Memory | 465.1 KiB / 434.4 MiB |
| Disk Used | 0 B |
| Cumulative Task Time | 5.2 min |
| Garbage Collection Time | 0.2 s |

## 8. Application Integration

The cloud application can call profile_data(df)
after loading a dataset.

The returned dictionary contains the following keys:

- row_count
- column_count
- data_types
- missing_values
- mean_values

The application will display and save these results
during cloud integration.

## 9. Limitations

- Testing was performed locally.
- Empty strings are not counted as missing values.
- Mean values are calculated for all numerical columns.
- Cloud execution, display, and storage are pending.

## 10. Status

Implementation: Completed.
Local testing: Passed.
Cloud integration: Pending.
Financial cost: 0 USD.

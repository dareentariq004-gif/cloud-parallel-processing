
# Data Loader Documentation

## 1. Project Information

- Project: Cloud-Based Parallel Data Processing Service
- Department: Data Processing & Analytics
- Prepared by: Darin
- Date: 07/12/2026
- Mission: Mission 4 - Data Loading
- Implementation Status: Completed
- Testing Status: Passed

## 2. Objective

The objective of this mission is to develop a reusable
data loading module capable of reading multiple data
formats using Apache Spark and PySpark.

The module provides a unified interface for loading
datasets into Spark DataFrames.

## 3. Technical Environment

| Technology | Version |
|---|---|
| Python | 3.11.9 |
| Apache Spark | 3.5.7 |
| PySpark | 3.5.7 |
| Java JDK | 17.0.19 |
| Py4J | 0.10.9.7 |
| Operating System | Windows |
| Development Environment | VS Code |
| Execution Mode | Spark Local Mode |
| Virtual Environment | .venv |

## 4. Module Information

- Package: data_processing
- Module: data_loader.py
- Module Path: data_processing/data_loader.py
- Test File: tests/test_data_loader.py
- Documentation: docs/data_loader.md

## 5. Supported File Formats

| Format | Extension | Supported |
|---|---|---|
| CSV | .csv | Yes |
| JSON Lines | .json | Yes |
| Parquet | .parquet | Yes |

The module supports automatic file format detection
and explicit file format selection.

## 6. Module Architecture

The Data Loader receives a file path and a SparkSession.

The loading process includes:

1. File path validation.
2. File format detection or explicit selection.
3. Supported format validation.
4. Selection of the appropriate loading function.
5. Creation of a Spark DataFrame.
6. Returning the DataFrame to the caller.

Data Flow:

Input File
    -> Path Validation
    -> Format Detection
    -> Format Validation
    -> Format-Specific Loader
    -> Spark DataFrame

## 7. Function Interface Documentation

### 7.1 validate_file_path()

Purpose:

Validate the input file path before loading data.

A missing file is rejected using FileNotFoundError.

### 7.2 detect_file_format()

Purpose:

Detect the file format based on the input file path.

Supported formats:

- csv
- json
- parquet

### 7.3 load_csv()

Function Signature:

```python
def load_csv(
    spark: SparkSession,
    file_path: str,
    header: bool = True,
    infer_schema: bool = True,
    delimiter: str = ",",
    schema: StructType | None = None
) -> DataFrame:
```

Parameters:

| Parameter | Type | Default |
|---|---|---|
| spark | SparkSession | Required |
| file_path | str | Required |
| header | bool | True |
| infer_schema | bool | True |
| delimiter | str | "," |
| schema | StructType or None | None |

Return Type: DataFrame

Purpose:

Load CSV data into a Spark DataFrame with configurable
headers, schema inference, delimiter and explicit schema.

Usage:

```python
df = load_csv(
    spark,
    "data/samples/sample_trips.csv",
    header=True,
    infer_schema=True
)
```

### 7.4 load_json()

Function Signature:

```python
def load_json(
    spark: SparkSession,
    file_path: str,
    multiline: bool = False,
    schema: StructType | None = None
) -> DataFrame:
```

Parameters:

| Parameter | Type | Default |
|---|---|---|
| spark | SparkSession | Required |
| file_path | str | Required |
| multiline | bool | False |
| schema | StructType or None | None |

Return Type: DataFrame

Purpose:

Load JSON data into a Spark DataFrame.

Usage:

```python
df = load_json(
    spark,
    "data/samples/sample_trips.json",
    multiline=False
)
```

### 7.5 load_parquet()

Function Signature:

```python
def load_parquet(
    spark: SparkSession,
    file_path: str
) -> DataFrame:
```

Parameters:

| Parameter | Type | Default |
|---|---|---|
| spark | SparkSession | Required |
| file_path | str | Required |

Return Type: DataFrame

Purpose:

Load Parquet data into a Spark DataFrame.

Usage:

```python
df = load_parquet(
    spark,
    "data/raw/yellow_tripdata_2024-01.parquet"
)
```

### 7.6 load_data()

Function Signature:

```python
def load_data(
    spark: SparkSession,
    file_path: str,
    file_format: str | None = None,
    **options
) -> DataFrame:
```

Parameters:

| Parameter | Type | Default |
|---|---|---|
| spark | SparkSession | Required |
| file_path | str | Required |
| file_format | str or None | None |
| options | Keyword Arguments | Optional |

Return Type: DataFrame

Purpose:

Provide a unified interface for loading supported
data formats.

This is the recommended public entry point for
integration with other application components.

Automatic Format Detection:

```python
df = load_data(
    spark,
    "data/raw/yellow_tripdata_2024-01.parquet"
)
```

Explicit Format Selection:

```python
df = load_data(
    spark,
    "data/samples/sample_trips.csv",
    file_format="csv",
    header=True,
    infer_schema=True
)
```

JSON Loading:

```python
df = load_data(
    spark,
    "data/samples/sample_trips.json",
    file_format="json",
    multiline=False
)
```

Format-specific options must match the parameters
accepted by the corresponding loading function.

## 8. Naming Conventions

The module follows the project technical standards:

- Python files: snake_case
- Functions: snake_case
- Variables: snake_case
- Classes: PascalCase
- Constants: UPPER_SNAKE_CASE
- Code identifiers: English

Important parameter names:

| Correct | Incorrect for this module |
|---|---|
| infer_schema | inferSchema |
| multiline | multiLine |
| file_path | filePath |
| file_format | fileFormat |

These names must remain consistent across the
application, processing modules and test files.

## 9. Dataset Information

### 9.1 Main Dataset

- Dataset: NYC Yellow Taxi Trip Records
- Period: January 2024
- Format: Parquet
- Records: 2,964,624
- Columns: 19

File Path:

data/raw/yellow_tripdata_2024-01.parquet

### 9.2 CSV Sample

- File: sample_trips.csv
- Location: data/samples/
- Purpose: CSV loading and consistency testing.

### 9.3 JSON Sample

- File: sample_trips.json
- Location: data/samples/
- Format: JSON Lines
- Records: 5
- Purpose: JSON loading and consistency testing.

## 10. Testing Strategy

The Data Loader was tested using:

- Real-world Parquet data.
- Small CSV sample data.
- Small JSON Lines sample data.
- Automatic format detection.
- Explicit format selection.
- Data consistency checks.
- Missing file handling.
- Unsupported format handling.

## 11. Test Results

| ID | Test | Result |
|---|---|---|
| DL01 | Parquet Loading | PASS |
| DL02 | CSV Loading | PASS |
| DL03 | JSON Loading | PASS |
| DL04 | Data Consistency | PASS |
| DL05 | Automatic Format Detection | PASS |
| DL06 | Explicit Format Selection | PASS |
| DL07 | Missing File Handling | PASS |
| DL08 | Unsupported Format Handling | PASS |

### Test Summary

| Metric | Result |
|---|---|
| Total Tests | 8 |
| Passed Tests | 8 |
| Failed Tests | 0 |
| Success Rate | 100% |

Final Output:

ALL DATA LOADER TESTS COMPLETED SUCCESSFULLY

## 12. Error Handling

### 12.1 Missing File

Expected Exception:

FileNotFoundError

Result: PASS

### 12.2 Unsupported File Format

Expected Exception:

ValueError

Result: PASS

## 13. Technical Issue and Resolution

During the initial CSV loading test, the following
error occurred:

TypeError: load_csv() got an unexpected keyword
argument 'inferSchema'

Root Cause:

The test used a parameter name that did not match
the Data Loader function interface.

The module uses:

infer_schema

Instead of:

inferSchema

Resolution:

The function signatures were inspected using
Python's inspect.signature() function.

The test code was corrected to match the existing
function interfaces.

All eight tests passed after the correction.

Lesson Learned:

Function interfaces must be documented and verified
before writing integration code or test cases.

## 14. Spark UI Monitoring

Application Name: DataLoaderTest

Spark Version: 3.5.7

### 14.1 Jobs

| Metric | Value |
|---|---|
| Completed Jobs | 58 |
| Scheduling Mode | FIFO |

### 14.2 Stages

| Metric | Value |
|---|---|
| Completed Stages | 58 |
| Skipped Stages | 17 |

### 14.3 Executors

| Metric | Value |
|---|---|
| Active Executors | 1 |
| Executor ID | driver |
| Available Cores | 8 |
| Completed Tasks | 79 |
| Failed Tasks | 0 |
| Total Tasks | 79 |
| Storage Memory Used | 2.8 MiB |
| Storage Memory Available Capacity | 434.4 MiB |
| Disk Used | 0 B |
| Input | 157.4 KiB |
| Shuffle Read | 5 KiB |
| Shuffle Write | 5 KiB |
| Cumulative Task Time | 2.4 min |
| Garbage Collection Time | 0.2 s |

All recorded tasks completed successfully.

## 15. Application Integration

The Data Loader is designed to be reused by other
project components.

Example:

```python
from data_processing.spark_session import (
    create_spark_session
)

from data_processing.data_loader import load_data

spark = create_spark_session(
    app_name="DataLoadingExample"
)

try:
    df = load_data(
        spark,
        "data/raw/yellow_tripdata_2024-01.parquet"
    )

    df.show(5)

finally:
    spark.stop()
```

The DataFrame returned by the Data Loader can be
used by future processing components:

- Data Profiling
- Data Preprocessing
- Linear Regression
- K-Means Clustering
- Time Aggregation
- Correlation Analysis

These components are planned for subsequent missions.

## 16. Limitations

- Testing was performed in Spark Local Mode.
- Multi-node distributed execution has not been verified.
- Cloud storage integration has not been verified.
- CSV and JSON tests used small sample datasets.
- Large-scale CSV and JSON performance was not evaluated.
- Performance scalability has not yet been evaluated.
- Spark UI cumulative task time is not equivalent to
  total wall-clock execution time.
- Spark UI input metrics do not represent the full
  uncompressed size of the original dataset.
- Successful loading does not guarantee data quality.
- Not all possible malformed input scenarios were tested.

## 17. Cost

Total Financial Cost: 0 USD

All tools used in this mission are free.

## 18. Conclusion

The Data Loader module was successfully implemented
and tested using Apache Spark and PySpark.

The module supports CSV, JSON and Parquet loading
through a reusable and unified function interface.

All eight defined tests passed successfully.

Spark UI monitoring confirmed that all 79 recorded
Spark tasks completed without task failures.

The module is ready for local reuse by subsequent
data processing components.

Cloud and distributed integration remain subject
to future verification.

Mission 4 Implementation and Testing: Completed.

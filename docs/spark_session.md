# Spark Session Module

## Module Information

- Project: Cloud-Based Parallel Data Processing Service
- Department: Data Processing & Analytics
- Developer: Darin
- Date: 2026-12-05
- Version: 1.0.0
- Module: data_processing/spark_session.py

## Purpose

Provide a centralized and reusable function for creating
or retrieving an Apache Spark session.

## Technology Stack

- Python 3.11.9
- PySpark 3.5.7
- Java JDK 17
- Py4J 0.10.9.7

## Public Function

`create_spark_session(app_name, master, log_level)`

### Parameters

| Parameter | Type | Default |
|---|---|---|
| app_name | str | CloudParallelProcessing |
| master | str or None | None |
| log_level | str | WARN |

### Return Type

SparkSession

## Usage Example

```python
from data_processing.spark_session import create_spark_session

spark = create_spark_session(
    master="local[2]",
    log_level="ERROR"
)
```

## Session Lifecycle

The calling application is responsible for managing
the Spark session lifecycle.

The session can be stopped using:

```python
spark.stop()
```

An existing Spark session may be reused.
Changing the master of an existing SparkContext
is not guaranteed.

## Test Results

### Local Parallelism Configuration

| Master | Expected | Actual | Status |
|---|---|---|---|
| local[1] | 1 | 1 | PASS |
| local[2] | 2 | 2 | PASS |
| local[4] | 4 | 4 | PASS |
| local[8] | 8 | 8 | PASS |

### Functional Tests

- Syntax validation: PASS
- Module import: PASS
- SparkSession creation: PASS
- Application name: PASS
- Master configuration: PASS
- Default parallelism: PASS
- Data processing: PASS

### Test Files

- tests/test_spark_architecture.py
- tests/test_spark_session.py

### Run Functional Test

```cmd
python -m tests.test_spark_session
```

## Integration Requirements

The application should import the public function
from data_processing.spark_session.

The master configuration must remain configurable.

When master is None, Spark uses the available
runtime configuration.

## Current Limitations

- Testing has been performed locally on Windows 10.
- Cloud deployment has not been tested.
- Distributed execution has not been tested.
- Performance and scalability have not been measured.
- Not all parameter combinations have been tested.
- Integration with the application is pending.
- Windows and Hadoop startup warnings remain.

## Development Cost

0 USD

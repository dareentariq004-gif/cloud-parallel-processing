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
---

## Cloud Compatibility — Databricks Serverless

### Date

12/12/2026

### Cloud Environment

- Platform: Databricks Free Edition
- Compute: Serverless
- Python Version: 3.12.3
- PySpark Version: 4.3.0.dev0
- Spark Version: 4.2.0

### Compatibility Issue

The original Spark session module used:

    spark.sparkContext.setLogLevel(log_level)

Databricks Serverless does not support direct access
to SparkContext.

This caused the following error:

    JVM_ATTRIBUTE_NOT_SUPPORTED

### Implemented Solution

The SparkContext configuration was placed inside
a try-except block:

    try:
        spark.sparkContext.setLogLevel(log_level)
    except (AttributeError, NotImplementedError):
        print("SparkContext is unavailable in this environment.")

This allows the Spark session to be returned even
when SparkContext is unavailable.

The original function name, parameters, and return
type remain unchanged.

### Local Compatibility Testing

The updated module was tested using:

    python -m tests.test_spark_session

| Test | Status |
|---|---|
| SparkSession Creation | PASS |
| Application Name | PASS |
| Master Configuration | PASS |
| Default Parallelism | PASS |
| Data Processing | PASS |

Total Tests: 5
Passed Tests: 5
Failed Tests: 0

### Cloud Compatibility Testing

The proposed solution was tested experimentally
in a Databricks notebook.

- Spark Session Creation: PASS
- DataFrame Creation: PASS
- Row Count Validation: PASS
- Expected Row Count: 10
- Actual Row Count: 10

### Limitations

- SparkContext remains unsupported on Serverless.
- Local and cloud library versions are different.
- The updated repository module requires a final
  cloud integration test after synchronization.
- Distributed scalability testing is not covered
  by this compatibility test.

## Current Status

- Local Compatibility: PASSED
- Experimental Cloud Compatibility: PASSED
- GitHub Update: COMPLETED
- Databricks Repository Synchronization: COMPLETED
- Official Cloud Spark Session Integration: PASSED
- Local Spark Version: 3.5.7
- Cloud Spark Version: 4.2.0
- Cloud Compute: Databricks Serverless
- Additional Cost: 0 USD

## Final Cloud Validation

The updated official `create_spark_session()` function
was successfully tested on Databricks Serverless.

The test created a DataFrame containing 10 records
and verified the record count successfully.

The function handled the unavailable SparkContext
without interrupting Spark DataFrame operations.

## Remaining Limitations

- Direct SparkContext access is not supported
  on Databricks Serverless.
- Other project modules require cloud execution tests.
- Distributed performance and scalability testing
  remain pending.
- Final shared cloud environment integration
  remains pending.
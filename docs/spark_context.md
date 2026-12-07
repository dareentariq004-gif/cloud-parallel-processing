
# Spark Context and Spark UI

## Module Information

- Project: Cloud-Based Parallel Data Processing Service
- Department: Data Processing & Analytics
- Developer: Darin
- Date: 2026-12-05
- Version: 1.0.0
- Related Module: data_processing/spark_session.py
- Test File: tests/test_spark_context.py

## Purpose

Understand and verify the functionality of SparkContext,
local parallel processing, task scheduling, and application
monitoring using Spark UI.

## Technology Stack

- Python 3.11.9
- Apache Spark 3.5.7
- PySpark 3.5.7
- Py4J 0.10.9.7
- Java JDK 17.0.19
- Scala 2.12.18
- Windows 10

## SparkContext

SparkContext is the main entry point for low-level Spark
functionality. It coordinates application execution,
task scheduling, and access to Spark computing resources.

SparkContext can be accessed through SparkSession using:

```python
sc = spark.sparkContext
```

## Test Configuration

| Parameter | Value |
|---|---|
| Application Name | SparkContextTest |
| Execution Mode | Local Mode |
| Master | local[2] |
| Default Parallelism | 2 |
| Number of Partitions | 4 |
| Dataset Size | 100,000 records |
| Operation | count() |
| Spark UI Port | 4040 |

## Spark UI Monitoring

The following Spark UI sections were reviewed:

### Jobs

Displays Spark jobs and their execution status.

- Completed Jobs: 2
- Failed Jobs: None observed

### Stages

Displays execution stages and their associated tasks.

- Completed Stages: 2
- Skipped Stages: 1
- Completed Tasks: 5

### Storage

Displays cached and persisted datasets.

No cached datasets were displayed because caching
and persistence were not used in this test.

### Environment

Displays runtime information and Spark configuration.

Java and Scala runtime versions were verified.

### Executors

Displays execution resources and task statistics.

| Metric | Observed Value |
|---|---|
| Active Executor Entries | 1 (driver) |
| Cores | 2 |
| Completed Tasks | 5 |
| Failed Tasks | 0 |
| Storage Memory Used | 25.9 KiB |
| Storage Memory Capacity | 434.4 MiB |
| Disk Used | 0 B |
| Shuffle Read | 236 B |
| Shuffle Write | 236 B |

### SQL / DataFrame

Displays DataFrame and SQL query execution information.

- Completed Queries: 1
- Query ID: 0
- Operation: count()
- Associated Jobs: 0 and 1
- Observed Query Duration: approximately 1 second

## Execution Plan

The observed execution plan included the following
operations:

1. Range
2. Project
3. Partial HashAggregate
4. Shuffle / Exchange
5. Final HashAggregate
6. AdaptiveSparkPlan

### Data Processing Flow

100,000 records
    -> 4 partitions
    -> 4 partial aggregation results
    -> Shuffle
    -> Final aggregation
    -> 1 output row

### Execution Metrics

| Metric | Observed Value |
|---|---|
| Range Output Rows | 100,000 |
| Partial Aggregation Output Rows | 4 |
| Final Aggregation Output Rows | 1 |
| Local Shuffle Bytes Read | 236 B |
| Remote Shuffle Bytes Read | 0 B |
| AdaptiveSparkPlan | Present |

## Test Execution

Run the following command from the project root:

```cmd
python -m tests.test_spark_context
```

Expected results:

- SparkContext information is displayed.
- Default parallelism is 2.
- Number of partitions is 4.
- Total record count is 100,000.
- Spark UI is accessible while the application is running.
- Pressing Enter stops the Spark session.

## Test Results

Status: PASSED

The local Spark application successfully processed
100,000 generated records using four partitions and
two local execution threads.

Spark UI monitoring and query execution plan inspection
were completed successfully.

The Spark session was stopped after the inspection.

## Integration Guidelines

- Use the shared SparkSession module.
- Reuse the create_spark_session function.
- Access SparkContext through SparkSession.
- Avoid unnecessary creation of SparkContext instances.
- Keep execution configuration adaptable to the deployment
  environment.
- Do not hardcode machine-specific IP addresses or
  temporary driver ports.

## Limitations

- Testing was performed in Local Mode only.
- Distributed cloud execution has not been tested.
- Local execution threads are not independent cloud workers.
- Caching and persistence have not been tested.
- The dataset was generated for testing purposes.
- Observed execution times are not formal benchmark results.
- The displayed Executor Task Time requires further verification.
- Cloud compatibility remains to be validated.

## Cost

Total cost of this test: USD 0.00.

## Conclusion

SparkContext, local parallel processing, Spark UI
monitoring, and execution plan inspection were
successfully verified.

The results provide a foundation for subsequent
data processing and analytics development.

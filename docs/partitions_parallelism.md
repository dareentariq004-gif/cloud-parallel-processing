# Partitions and Parallelism

## Project Information

- Project: Cloud-Based Parallel Data Processing Service
- Department: Data Processing & Analytics
- Prepared by: Darin
- Date: 06/12/2026

## Objective

Understand, implement, and verify data partitioning,
local parallel processing, repartitioning, coalescing,
and task execution using Apache Spark.

## Technology Stack

- Python 3.11.9
- Apache Spark 3.5.7
- PySpark 3.5.7
- Py4J 0.10.9.7
- Java JDK 17.0.19
- Windows 10

## Partitions

A partition is a logical division of a dataset.

Apache Spark divides datasets into partitions to
enable parallel processing.

Each task generally processes one partition
within a stage.

The number of partitions can affect:

- Parallelism
- Resource utilization
- Task scheduling
- Execution performance
- Data distribution

## Parallelism

Parallelism allows multiple tasks to be executed
concurrently using available computing resources.

The test was performed using:

```python
master="local[2]"
```

This configuration provides two local execution
threads for Spark task processing.

## Repartition

The repartition() method changes the number of
partitions by redistributing data through a shuffle.

It can increase or decrease the number of partitions.

Example:

```python
df.repartition(12)
```

## Coalesce

The coalesce() method is commonly used to reduce
the number of partitions without requiring a
full shuffle.

Example:

```python
df.coalesce(6)
```

## Shuffle

Shuffle is the redistribution of data between
partitions during Spark execution.

Shuffle operations may increase computational,
memory, disk, and network overhead.

Common operations that may require shuffle include:

- repartition()
- groupBy()
- join()
- orderBy()

## Implementation

Test file:

`tests/test_partitions_parallelism.py`

The test uses the reusable SparkSession module:

`data_processing/spark_session.py`

Application name:

`PartitionsParallelismTest`

## Test Execution

Run the following command from the project root:

```cmd
python -m tests.test_partitions_parallelism
```

## Test Results

The test completed successfully.

Verified results include:

- Partition management
- Repartitioning
- Coalescing
- Record count preservation
- Data integrity

Final terminal output:

```text
All Partitions and Parallelism tests passed successfully!
```

## Spark UI Verification

Spark UI was used to monitor and verify
application execution.

### Jobs

| Metric | Result |
|---|---:|
| Completed Jobs | 42 |
| Scheduling Mode | FIFO |

### Stages

| Metric | Result |
|---|---:|
| Completed Stages | 42 |
| Skipped Stages | 45 |

Skipped stages do not necessarily indicate failure.
Spark may reuse previously available stage outputs.

### Executors

| Metric | Result |
|---|---:|
| Active Executors | 1 |
| Executor ID | driver |
| Dead Executors | 0 |
| Available Cores | 2 |
| Completed Tasks | 143 |
| Failed Tasks | 0 |
| Active Tasks | 0 |
| Storage Memory Used | 800.9 KiB |
| Storage Memory Capacity | 434.4 MiB |
| Disk Used | 0 B |
| Total Task Time | 2.5 min |
| Garbage Collection Time | 0.2 s |

### Shuffle Metrics

| Metric | Result |
|---|---:|
| Shuffle Read | 8 MiB |
| Shuffle Write | 9 MiB |

These values represent cumulative shuffle activity
during the application execution.

### SQL / DataFrame

| Metric | Result |
|---|---:|
| Completed Queries | 13 |

The SQL / DataFrame interface confirmed the
successful execution of DataFrame operations.

## Key Findings

- Spark successfully processed partitioned data.
- Multiple tasks were executed using local resources.
- Partition counts can be modified.
- Repartitioning involves data redistribution.
- Coalescing can reduce the number of partitions.
- Record counts and tested data integrity were preserved.
- Spark UI provides execution monitoring.
- No failed tasks were recorded.

## Project Relevance

Partitioning and parallelism are fundamental to
the Cloud-Based Parallel Data Processing Service.

These concepts will support:

- Large-scale data processing
- Data preprocessing
- Analytical operations
- Resource utilization
- Distributed execution
- Performance evaluation
- Scalability testing

## Limitations

- Testing was performed in Local Mode.
- Synthetic datasets were used.
- Distributed cloud execution has not been tested.
- No formal speedup or scalability analysis was conducted.
- Total Task Time is cumulative task execution time,
  not total application wall-clock time.
- Shuffle metrics represent the entire test application.
- Execution metrics may vary between test runs.
- Detailed physical execution plans were not analyzed.

## Status

Implementation, local testing, and Spark UI
verification completed successfully.
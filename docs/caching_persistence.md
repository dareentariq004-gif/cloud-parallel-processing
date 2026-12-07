
# Caching and Persistence

## Project Information

- Project: Cloud-Based Parallel Data Processing Service
- Department: Data Processing & Analytics
- Prepared by: Darin
- Date: 06/12/2026
- Task: 2.8 - Caching and Persistence

## Objective

Understand, implement, and verify Spark caching and
persistence mechanisms, including data reuse, storage
levels, memory consumption, and resource management.

## Technology Stack

- Python 3.11.9
- Apache Spark 3.5.7
- PySpark 3.5.7
- Java JDK 17.0.19
- Windows 10
- Execution Mode: local[2]

## Key Concepts

### Caching

Caching allows Spark to retain computed data for reuse
in subsequent operations, potentially reducing repeated
computation.

The cache() method uses the default DataFrame storage
level, MEMORY_AND_DISK_DESER.

### Persistence

Persistence allows developers to explicitly specify
the storage level using persist().

The storage level selected in this experiment was
StorageLevel.MEMORY_AND_DISK.

### Unpersist

The unpersist() method removes persisted data and
releases the associated storage resources.

### Lazy Evaluation

Calling cache() or persist() does not immediately
materialize the entire DataFrame.

An action such as count() triggers computation and
materialization of the required cached partitions.

## Test Implementation

Test file:

`tests/test_caching_persistence.py`

The experiment included five phases:

1. Execution without caching.
2. Cache materialization.
3. Reusing cached data.
4. Removing cached data using unpersist().
5. Persistence using an explicit storage level.

## Dataset Information

| Property | Value |
|---|---|
| Dataset Type | Synthetic |
| Original Records | 1,000,000 |
| Filtered Records | 500,000 |
| Initial Partitions | 4 |
| Local Execution Threads | 2 |

The dataset was processed by adding a squared-value
column and filtering even numbers.

## Test Results

| Test | Result |
|---|---|
| Cache Enabled | PASS |
| Record Count | PASS |
| Consistent Record Counts | PASS |
| Cache Removed | PASS |
| Persistence | PASS |
| Data Integrity - Record Count | PASS |

All implemented assertions passed successfully.

## Execution Time

The measured execution time for counting records
after cache materialization was:

0.2214 seconds.

This measurement represents a single experimental
execution and is not a formal performance benchmark.

## Spark UI Verification

The Storage tab was used to verify cached partitions,
storage levels, and memory consumption.

### Storage Comparison

| Metric | Cache | Persistence |
|---|---|---|
| RDD ID | 11 | 32 |
| Cached Partitions | 4 | 4 |
| Fraction Cached | 100% | 100% |
| Memory Usage | 4.3 MiB | 2.9 MiB |
| Disk Usage | 0.0 B | 0.0 B |
| Storage Format | Deserialized | Serialized |
| Replication | 1x | 1x |

### Memory Consumption Analysis

Observed memory reduction:

4.3 - 2.9 = 1.4 MiB

Approximate percentage reduction:

(1.4 / 4.3) * 100 = 32.6%

The serialized storage configuration consumed
approximately 32.6% less cache storage memory in
this specific experiment.

## Key Findings

- Spark successfully cached all four partitions.
- Cached data was available for subsequent operations.
- Record counts remained consistent.
- Explicit storage levels were successfully configured.
- Cached data was successfully unpersisted.
- Serialized storage consumed less memory in this test.
- Spark UI confirmed successful cache materialization.
- No disk storage was required during the observations.

## Project Relevance

Caching and persistence can support repeated data
processing and analytical operations, including:

- Data Profiling
- Data Preprocessing
- Linear Regression
- K-Means Clustering
- Time Aggregation
- Correlation Analysis

Appropriate storage levels may help manage limited
computing resources during local and cloud execution.

## Limitations

- Testing was performed in Local Mode.
- Synthetic data was used.
- Distributed cloud execution was not tested.
- Execution time was measured in a single run.
- Memory measurements were rounded by Spark UI.
- Memory reduction cannot be generalized to all datasets.
- Record count consistency does not establish full
  equality of all data values.
- A formal performance benchmark was not conducted.
- Disk fallback behavior was not tested.

## Status

Implementation, functional testing, and Spark UI
verification completed successfully.

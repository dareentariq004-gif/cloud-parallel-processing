# RDD and DataFrame

## Module Information

- Project: Cloud-Based Parallel Data Processing Service
- Department: Data Processing & Analytics
- Developer: Darin
- Date: 2026-12-06
- Version: 1.0.0
- Test File: tests/test_rdd_dataframe.py
- Test Function: test_rdd_dataframe()

## Purpose

Understand and verify the functionality of RDD and
DataFrame in Apache Spark and compare their
data processing results.

## Technology Stack

- Python 3.11.9
- Apache Spark 3.5.7
- PySpark 3.5.7
- Py4J 0.10.9.7
- Java JDK 17.0.19
- Scala 2.12.18
- Windows 10

## RDD

RDD stands for Resilient Distributed Dataset.

It is a fault-tolerant collection of elements
that can be processed in parallel.

RDD operations tested:

- parallelize()
- collect()
- getNumPartitions()
- map()
- sum()

## DataFrame

A DataFrame is a distributed collection of data
organized into named columns with a defined schema.

DataFrame operations tested:

- toDF()
- show()
- printSchema()
- select()
- sum()
- first()
- count()

## RDD vs DataFrame

| Feature | RDD | DataFrame |
|---|---|---|
| Abstraction | Low-level | High-level |
| Structure | Collection | Rows and columns |
| Schema | Not enforced | Defined |
| SQL Support | Indirect | Supported |
| Catalyst Optimization | No | Yes |

## Test Configuration

- Application Name: RDDDataFrameTest
- Execution Mode: Local Mode
- Master: local[2]
- Input Records: 10
- RDD Partitions: 2
- Expected Sum: 55

## Test Results

| Test | Result |
|---|---|
| RDD Creation | PASS |
| RDD Partition Count | PASS |
| RDD Sum | PASS |
| DataFrame Conversion | PASS |
| DataFrame Sum | PASS |
| DataFrame Record Count | PASS |
| Results Comparison | PASS |

All RDD and DataFrame tests passed successfully.

## Execution Command

```cmd
python -m tests.test_rdd_dataframe
```

## Project Technical Decision

DataFrame is the proposed primary data abstraction
for data loading, preprocessing, statistical analysis,
and Spark MLlib operations.

RDD is used to understand low-level Spark processing.

## Limitations

- Testing was performed in Local Mode.
- The input dataset is synthetic.
- Distributed cloud execution has not been tested.
- No performance comparison was conducted.
- collect() should be avoided for large datasets.

## Status

Implementation and testing completed successfully.
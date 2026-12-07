# Transformations, Actions and Lazy Evaluation

## Module Information

- Project: Cloud-Based Parallel Data Processing Service
- Department: Data Processing & Analytics
- Developer: Darin
- Date: 2026-12-06
- Version: 1.0.0
- Status: Completed

## Purpose

Understand, implement, and verify Spark transformations,
actions, and lazy evaluation as fundamental concepts
for parallel data processing.

## Technology Stack

- Python 3.11.9
- Apache Spark 3.5.7
- PySpark 3.5.7
- Py4J 0.10.9.7
- Java JDK 17
- Scala 2.12.18
- Windows 10

## Transformations

Transformations are operations that create a new
DataFrame or RDD from an existing one.

Spark records these operations in an execution plan
without immediately computing the resulting data.

Common transformations:

- filter()
- select()
- withColumn()
- map()
- flatMap()
- distinct()
- repartition()

Transformations do not modify the original DataFrame.

## Actions

Actions trigger the execution of the operations
required to produce a result.

Common actions:

- count()
- show()
- collect()
- first()
- take()

The collect() action should be used carefully because
it transfers all resulting records to the driver.

## Lazy Evaluation

Lazy Evaluation is a Spark execution mechanism in
which transformations are evaluated when an action
requires their results.

This allows Spark to build and optimize execution
plans before performing the required computations.

Execution workflow:

1. Create a DataFrame.
2. Define transformations.
3. Build the logical execution plan.
4. Trigger an action.
5. Optimize and execute the required operations.
6. Return the result.

## Implementation

The reusable Spark session module was used:

`data_processing/spark_session.py`

The following test files were implemented:

- tests/test_transformations_actions.py
- tests/test_lazy_evaluation.py

## Test 1: Transformations and Actions

### Execution Command

```cmd
python -m tests.test_transformations_actions
```

### Expected and Actual Results

| Value | Squared Value |
|-------|---------------|
| 6     | 36            |
| 7     | 49            |
| 8     | 64            |
| 9     | 81            |
| 10    | 100           |

Total Records: 5

### Validation Results

- Record Count: PASS
- Transformations Results: PASS
- Original DataFrame Unchanged: PASS

All Transformations and Actions tests passed
successfully.

## Test 2: Lazy Evaluation

### Execution Command

```cmd
python -m tests.test_lazy_evaluation
```

### Phase 1: Before Action

- Transformations were defined.
- No action was executed.
- No Spark jobs were observed in Spark UI.

### Phase 2: After Action

The count() action triggered Spark execution.

Observed results:

- Total Records: 50,000
- Record Count: PASS
- Completed Jobs: 2
- Job 0 Tasks: 4/4
- Job 1 Tasks: 1/1
- Failed Tasks: None observed

The action executed successfully.

## Spark UI Verification

Spark UI was used to monitor application execution
before and after triggering the action.

| Metric | Before Action | After Action |
|--------|---------------|--------------|
| Completed Jobs | 0 | 2 |
| Executed Action | None | count() |
| Execution Triggered | No | Yes |

The observations confirm lazy evaluation behavior
for the tested DataFrame operations.

## Project Relevance

Transformations, actions, and lazy evaluation will
support the following project components:

- Data Loading
- Data Profiling
- Data Cleaning
- Data Preprocessing
- Data Aggregation
- Statistical Analysis
- Machine Learning
- Parallel Data Processing

These concepts provide a foundation for implementing
efficient data processing pipelines.

## Limitations

- Testing was performed in Local Mode.
- Synthetic datasets were used.
- Distributed cloud execution has not been tested.
- No performance comparison was conducted.
- The number of Spark jobs may vary depending on
  the execution plan and Spark configuration.
- Windows-related warnings were observed but did
  not prevent successful execution.

## Status

Implementation, local testing, and Spark UI
verification completed successfully.
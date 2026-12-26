# Cloud Performance Benchmark Report

Project: Cloud-Based Parallel Data Processing Service
Prepared by: Shahd
Date: 2026-12-18

## 1. Environment

- Platform: Databricks Free Edition
- Compute: Serverless
- Processing Engine: Apache Spark
- Dataset: Generated Spark Range
- Dataset Size: 100,000 rows

## 2. Methodology

- Partition counts: 1, 2, 4, 8
- Operation: GroupBy and Count
- Initial benchmark: One run per configuration
- Repeated benchmark: Three runs per configuration
- Warm-up: 1,000-row count operation
- Execution order: Randomized
- Measurement: Python time.perf_counter()
- Summary metric: Median execution time

## 3. Initial Benchmark Results

| Partitions | Time (seconds) |
|---|---:|
| 1 | 0.228 |
| 2 | 0.249 |
| 4 | 0.282 |
| 8 | 0.259 |

## 4. Repeated Benchmark Results

| Partitions | Median Time (seconds) |
|---|---:|
| 1 | 0.194 |
| 2 | 0.241 |
| 4 | 0.242 |
| 8 | 0.278 |

All 12 repeated runs passed row-count validation.

## 5. Analysis

One partition had the lowest median time in this
small synthetic workload.

Increasing partitions did not improve measured
performance in this experiment.

The measurements are preliminary and are not
sufficient to establish general Spark scalability.

## 6. Limitations

- Partitions are not equivalent to cloud workers.
- Worker counts were not explicitly controlled.
- The dataset was synthetic and relatively small.
- Serverless scheduling and caching may affect timing.
- Full NYC Taxi workload benchmarks remain pending.
- Results do not demonstrate multi-worker speedup.

## 7. Conclusion

The Spark partition benchmark executed successfully
in Databricks Serverless.

The experiment demonstrates successful workload
execution under different partition configurations.

Explicit worker-scaling validation remains unresolved.

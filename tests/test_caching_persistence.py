
from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql.functions import col

from data_processing.spark_session import create_spark_session


def test_caching_persistence():

    spark = create_spark_session(
        app_name="CachingPersistenceTest",
        master="local[2]"
    )

    try:
        spark.sparkContext.setLogLevel("ERROR")

        df = spark.range(
            0,
            1000000,
            numPartitions=4
        )

        processed_df = df.withColumn(
            "squared",
            col("id") * col("id")
        ).filter(col("id") % 2 == 0)

        # Phase 1: Without caching
        print("\nPHASE 1: Without Caching")

        start = perf_counter()
        original_count = processed_df.count()
        original_time = perf_counter() - start

        print("Record Count:", original_count)
        print(f"Execution Time: {original_time:.4f} seconds")

        # Phase 2: Cache
        print("\nPHASE 2: Caching")

        processed_df.cache()

        start = perf_counter()
        cached_count = processed_df.count()
        cache_time = perf_counter() - start

        print("Is Cached:", processed_df.is_cached)
        print("Storage Level:", processed_df.storageLevel)
        print(f"Cache Materialization Time: {cache_time:.4f} seconds")

        assert processed_df.is_cached
        print("PASS: Cache Enabled")

        # Phase 3: Reuse cached data
        print("\nPHASE 3: Reusing Cached Data")

        start = perf_counter()
        reused_count = processed_df.count()
        reuse_time = perf_counter() - start

        print("Record Count:", reused_count)
        print(f"Execution Time: {reuse_time:.4f} seconds")

        assert original_count == cached_count == reused_count == 500000

        print("PASS: Record Count")
        print("PASS: Consistent Results")

        print("\nSpark UI:", spark.sparkContext.uiWebUrl)
        input("Check Storage tab, then press Enter...")

        # Phase 4: Unpersist
        print("\nPHASE 4: Unpersist")

        processed_df.unpersist(blocking=True)

        assert not processed_df.is_cached

        print("Is Cached:", processed_df.is_cached)
        print("PASS: Cache Removed")

        # Phase 5: Persistence
        print("\nPHASE 5: Persistence")

        processed_df.persist(StorageLevel.MEMORY_AND_DISK)

        persisted_count = processed_df.count()

        print("Storage Level:", processed_df.storageLevel)
        print("Record Count:", persisted_count)

        assert processed_df.storageLevel == StorageLevel.MEMORY_AND_DISK
        assert persisted_count == original_count

        print("PASS: Persistence")
        print("PASS: Data Integrity")

        print("\nAll Caching and Persistence tests passed successfully!")

        input("\nCheck Spark UI, then press Enter to stop...")

        processed_df.unpersist(blocking=True)

    finally:
        spark.stop()


if __name__ == "__main__":
    test_caching_persistence()

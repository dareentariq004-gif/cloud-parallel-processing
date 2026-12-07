
from pyspark.sql.functions import spark_partition_id, col
from data_processing.spark_session import create_spark_session


def test_partitions_parallelism():

    spark = create_spark_session(
        app_name="PartitionsParallelismTest",
        master="local[2]"
    )

    try:
        spark.sparkContext.setLogLevel("ERROR")

        total_records = 100000

        print("\n=== Spark Information ===")

        print("Spark Master:", spark.sparkContext.master)
        print("Default Parallelism:",
              spark.sparkContext.defaultParallelism)

        # Create the original DataFrame
        df = spark.range(
            0,
            total_records,
            numPartitions=4
        )

        print("\n=== Original DataFrame ===")

        print("Number of Partitions:",
              df.rdd.getNumPartitions())

        print("Total Records:", df.count())

        df.groupBy(
            spark_partition_id().alias("partition_id")
        ).count().orderBy("partition_id").show()

        # Increase the number of partitions
        repartitioned_df = df.repartition(8)

        print("\n=== After Repartition ===")

        print("Number of Partitions:",
              repartitioned_df.rdd.getNumPartitions())

        print("Total Records:", repartitioned_df.count())

        repartitioned_df.groupBy(
            spark_partition_id().alias("partition_id")
        ).count().orderBy("partition_id").show()

        # Reduce the number of partitions
        coalesced_df = repartitioned_df.coalesce(2)

        print("\n=== After Coalesce ===")

        print("Number of Partitions:",
              coalesced_df.rdd.getNumPartitions())

        print("Total Records:", coalesced_df.count())

        coalesced_df.groupBy(
            spark_partition_id().alias("partition_id")
        ).count().orderBy("partition_id").show()

        # Validate the results
        assert df.rdd.getNumPartitions() == 4
        assert repartitioned_df.rdd.getNumPartitions() == 8
        assert coalesced_df.rdd.getNumPartitions() == 2

        assert df.count() == total_records
        assert repartitioned_df.count() == total_records
        assert coalesced_df.count() == total_records

        # Verify that all original records are preserved
        for result_df in (repartitioned_df, coalesced_df):
            assert result_df.exceptAll(df).count() == 0
            assert df.exceptAll(result_df).count() == 0

        print("\nPASS: Original Partitions")
        print("PASS: Repartition")
        print("PASS: Coalesce")
        print("PASS: Record Count")
        print("PASS: Data Integrity")

        print("\nAll Partitions and Parallelism tests passed successfully!")

        print("\nSpark UI:", spark.sparkContext.uiWebUrl)

        input("\nCheck Spark UI, then press Enter to stop...")

    finally:
        spark.stop()


if __name__ == "__main__":
    test_partitions_parallelism()

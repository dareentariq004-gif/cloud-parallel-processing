from data_processing.spark_session import create_spark_session
from pyspark.sql.functions import sum as spark_sum


def test_rdd_dataframe():

    spark = create_spark_session(
        app_name="RDDDataFrameTest",
        master="local[2]"
    )

    try:
        sc = spark.sparkContext

        numbers = list(range(1, 11))

        # RDD Test
        print("\n===== RDD TEST =====")

        rdd = sc.parallelize(numbers, 2)

        print("RDD Data:", rdd.collect())
        print("RDD Partitions:", rdd.getNumPartitions())

        rdd_total = rdd.sum()

        print("RDD Total:", rdd_total)

        assert rdd_total == 55
        assert rdd.getNumPartitions() == 2

        # DataFrame Test
        print("\n===== DATAFRAME TEST =====")

        df = rdd.map(lambda number: (number,)).toDF(["number"])

        df.show()
        df.printSchema()

        print("DataFrame Partitions:", df.rdd.getNumPartitions())

        df_total = df.select(
            spark_sum("number").alias("total")
        ).first()["total"]

        print("DataFrame Total:", df_total)

        assert df_total == 55
        assert df.count() == 10

        # Compare Results
        assert rdd_total == df_total

        print("\nPASS: RDD Test")
        print("PASS: DataFrame Test")
        print("PASS: Results Comparison")

        print("\nAll RDD and DataFrame tests passed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    test_rdd_dataframe()
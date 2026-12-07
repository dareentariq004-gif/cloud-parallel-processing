from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as spark_sum

from data_processing.spark_session import create_spark_session


def test_create_spark_session():
    spark = create_spark_session(
        master="local[2]",
        log_level="ERROR"
    )

    try:
        assert isinstance(spark, SparkSession)
        print("PASS: SparkSession created")

        assert spark.sparkContext.appName == "CloudParallelProcessing"
        print("PASS: Application name")

        assert spark.sparkContext.master == "local[2]"
        print("PASS: Master configuration")

        assert spark.sparkContext.defaultParallelism == 2
        print("PASS: Default parallelism")

        df = spark.range(1, 11, numPartitions=2)

        total = df.select(
            spark_sum("id").alias("total")
        ).first()["total"]

        assert total == 55
        print("PASS: Data processing")

        print("All SparkSession tests passed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    test_create_spark_session()

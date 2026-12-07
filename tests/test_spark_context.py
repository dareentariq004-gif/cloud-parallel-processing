from data_processing.spark_session import create_spark_session


def test_spark_context():
    spark = create_spark_session(
        app_name="SparkContextTest",
        master="local[2]",
        log_level="ERROR"
    )

    try:
        sc = spark.sparkContext

        print("Application Name:", sc.appName)
        print("Application ID:", sc.applicationId)
        print("Master:", sc.master)
        print("Default Parallelism:", sc.defaultParallelism)
        print("Spark UI URL:", sc.uiWebUrl)

        df = spark.range(1, 100001, numPartitions=4)

        print("Number of Partitions:", df.rdd.getNumPartitions())
        print("Total Records:", df.count())

        input("Press Enter to stop Spark...")

    finally:
        spark.stop()


if __name__ == "__main__":
    test_spark_context()

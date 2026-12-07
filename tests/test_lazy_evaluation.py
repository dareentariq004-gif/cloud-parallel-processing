from pyspark.sql.functions import col
from data_processing.spark_session import create_spark_session


def test_lazy_evaluation():

    spark = create_spark_session(
        app_name="LazyEvaluationTest",
        master="local[2]"
    )

    try:
        spark.sparkContext.setLogLevel("ERROR")

        # Phase 1: Create DataFrame
        df = spark.range(
            1, 100001, numPartitions=4
        )

        # Phase 2: Define transformations
        result_df = (
            df.filter(col("id") > 50000)
            .withColumn("squared", col("id") * col("id"))
            .select("id", "squared")
        )

        print("\nPHASE 1: Before Action")
        print("Transformations defined.")
        print("No action has been executed.")
        print("Spark UI:", spark.sparkContext.uiWebUrl)

        input("\nCheck Spark UI, then press Enter...")

        # Phase 3: Execute action
        print("\nPHASE 2: After Action")

        record_count = result_df.count()

        print("Total Records:", record_count)

        assert record_count == 50000

        print("PASS: Record Count")
        print("Action executed successfully.")

        input("\nCheck Spark UI, then press Enter to stop...")

    finally:
        spark.stop()


if __name__ == "__main__":
    test_lazy_evaluation()
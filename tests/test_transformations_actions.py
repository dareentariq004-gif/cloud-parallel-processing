from pyspark.sql.functions import col
from data_processing.spark_session import create_spark_session


def test_transformations_actions():

    spark = create_spark_session(
        app_name="TransformationsActionsTest",
        master="local[2]"
    )

    try:
        spark.sparkContext.setLogLevel("ERROR")

        # 1. Create the original DataFrame
        df = spark.range(1, 11)

        # 2. Apply transformations
        filtered_df = df.filter(col("id") > 5)

        transformed_df = filtered_df.withColumn(
            "squared",
            col("id") * col("id")
        )

        result_df = transformed_df.select(
            "id",
            "squared"
        )

        print("Transformations defined successfully.")

        # 3. Display the execution plan
        print("\nExecution Plan:")
        result_df.explain()

        # 4. Execute actions
        print("\nFinal DataFrame:")
        result_df.show()

        record_count = result_df.count()

        print("Total Records:", record_count)

        # 5. Validate results
        assert record_count == 5
        print("PASS: Record Count")

        actual_results = [
            (row.id, row.squared)
            for row in result_df.orderBy("id").collect()
        ]

        expected_results = [
            (6, 36),
            (7, 49),
            (8, 64),
            (9, 81),
            (10, 100)
        ]

        assert actual_results == expected_results
        print("PASS: Transformations Results")

        assert df.count() == 10
        print("PASS: Original DataFrame Unchanged")

        print("\nAll Transformations and Actions tests passed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    test_transformations_actions()
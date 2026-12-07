from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("FirstSparkTest")
    .master("local[2]")
    .getOrCreate()
)

print("Spark is running successfully!")
print("Spark Version:", spark.version)

spark.stop()

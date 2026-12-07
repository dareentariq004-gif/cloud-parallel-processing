from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("SparkArchitectureTest")
    .master("local[8]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

sc = spark.sparkContext

print("Application Name:", sc.appName)
print("Application ID:", sc.applicationId)
print("Spark Version:", spark.version)
print("Master:", sc.master)
print("Default Parallelism:", sc.defaultParallelism)

spark.stop()

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum

spark = (
    SparkSession.builder
    .appName("ParallelProcessingTest")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.range(1, 11, numPartitions=2)

print("Dataset:")
df.show()

print("Number of partitions:", df.rdd.getNumPartitions())

print("Total sum:")
df.select(sum("id").alias("total")).show()

spark.stop()

from pyspark.sql import SparkSession


def create_spark_session(
    app_name: str = "CloudParallelProcessing",
    master: str | None = None,
    log_level: str = "WARN"
) -> SparkSession:
    """Create or retrieve a Spark session."""

    builder = SparkSession.builder.appName(app_name)

    if master is not None:
        builder = builder.master(master)

    spark = builder.getOrCreate()

    try:
        spark.sparkContext.setLogLevel(log_level)
    except (AttributeError, NotImplementedError):
        print("SparkContext is unavailable in this environment.")

    return spark
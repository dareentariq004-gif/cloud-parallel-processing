
from pyspark.sql import DataFrame
from pyspark.sql.functions import col
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator


def prepare_regression_data(
    df: DataFrame,
    feature_col: str,
    label_col: str
) -> DataFrame:

    data = df.select(
        col(feature_col).cast("double").alias("feature"),
        col(label_col).cast("double").alias("label")
    )

    data = data.dropna()

    data = data.filter(
        (col("feature") > 0) &
        (col("label") > 0)
    )

    assembler = VectorAssembler(
        inputCols=["feature"],
        outputCol="features"
    )

    data = assembler.transform(data)

    return data.select("features", "label")


def train_linear_regression(
    df: DataFrame
) -> tuple:

    train_data, test_data = df.randomSplit(
        [0.8, 0.2],
        seed=42
    )

    regression = LinearRegression(
        featuresCol="features",
        labelCol="label"
    )

    model = regression.fit(train_data)

    predictions = model.transform(test_data)

    return model, predictions


def run_linear_regression(
    df: DataFrame,
    feature_col: str,
    label_col: str
) -> dict:

    prepared_data = prepare_regression_data(
        df, feature_col, label_col
    )

    model, predictions = train_linear_regression(
        prepared_data
    )

    evaluator = RegressionEvaluator(
        labelCol="label",
        predictionCol="prediction"
    )

    rmse = evaluator.evaluate(
        predictions,
        {evaluator.metricName: "rmse"}
    )

    r2 = evaluator.evaluate(
        predictions,
        {evaluator.metricName: "r2"}
    )

    return {
        "feature_column": feature_col,
        "label_column": label_col,
        "coefficient": float(model.coefficients[0]),
        "intercept": float(model.intercept),
        "rmse": rmse,
        "r2": r2,
        "predictions": predictions
    }

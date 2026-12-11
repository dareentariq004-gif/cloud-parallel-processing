
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator


def prepare_clustering_data(
    df: DataFrame,
    feature_cols: list[str]
) -> DataFrame:
    """Prepare and scale features for K-Means clustering."""

    if not feature_cols:
        raise ValueError("Feature columns must not be empty.")

    if len(set(feature_cols)) != len(feature_cols):
        raise ValueError("Feature columns must be unique.")

    for col in feature_cols:
        if col not in df.columns:
            raise ValueError(f"Column not found: {col}")

        if not isinstance(df.schema[col].dataType, NumericType):
            raise ValueError(f"Column must be numeric: {col}")

    # Select the required columns
    prepared_df = df.select(*feature_cols)

    # Remove missing values
    prepared_df = prepared_df.dropna()

    # Remove negative and infinite values
    for col in feature_cols:
        prepared_df = prepared_df.filter(
            (F.col(col) >= 0) &
            (F.col(col) < float("inf"))
        )

    if not prepared_df.take(1):
        raise ValueError("No valid data available for clustering.")

    # Combine features into one vector
    assembler = VectorAssembler(
        inputCols=feature_cols,
        outputCol="raw_features"
    )

    assembled_df = assembler.transform(prepared_df)

    # Scale the features
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withStd=True,
        withMean=True
    )

    scaler_model = scaler.fit(assembled_df)
    scaled_df = scaler_model.transform(assembled_df)

    return scaled_df


def train_k_means(
    df: DataFrame,
    k: int = 3
) -> tuple:
    """Train a K-Means model and generate cluster predictions."""

    if not isinstance(k, int) or k < 2:
        raise ValueError("K must be an integer greater than or equal to 2.")

    if df.select("features").distinct().limit(k).count() < k:
        raise ValueError("Not enough distinct feature vectors.")

    kmeans = KMeans(
        featuresCol="features",
        predictionCol="prediction",
        k=k,
        maxIter=20,
        seed=42
    )

    model = kmeans.fit(df)
    predictions = model.transform(df)

    return model, predictions


def run_k_means(
    df: DataFrame,
    feature_cols: list[str],
    k: int = 3
) -> dict:
    """Run the complete K-Means clustering process."""

    # Prepare the data
    prepared_df = prepare_clustering_data(
        df,
        feature_cols
    )

    # Train the model
    model, predictions = train_k_means(
        prepared_df,
        k
    )

    # Evaluate clustering quality
    evaluator = ClusteringEvaluator(
        featuresCol="features",
        predictionCol="prediction",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean"
    )

    if predictions.select("prediction").distinct().count() < 2:
        raise ValueError("Silhouette evaluation requires at least two clusters.")

    silhouette_score = evaluator.evaluate(predictions)

    # Extract cluster centers
    cluster_centers = [
        center.tolist()
        for center in model.clusterCenters()
    ]

    # Count records in each cluster
    cluster_sizes = {
        int(row["prediction"]): int(row["count"])
        for row in predictions.groupBy("prediction").count().collect()
    }

    # Return the final results
    return {
        "feature_columns": feature_cols,
        "k": k,
        "silhouette_score": float(silhouette_score),
        "cluster_centers": cluster_centers,
        "cluster_sizes": cluster_sizes,
        "predictions": predictions
    }

# Linear Regression

## 1. Overview

Linear Regression is a supervised machine learning algorithm used to predict a numerical value based on one or more input features.

In this project, Linear Regression is used to predict the taxi fare based on the trip distance using Apache Spark MLlib.

## 2. Objectives

- Implement a Linear Regression model using PySpark.
- Prepare the data for model training.
- Train and evaluate the model.
- Generate predictions.
- Test the implementation using sample and real data.
- Monitor execution using Spark UI.

## 3. Technical Environment

| Technology | Version |
|---|---|
| Python | 3.11.9 |
| PySpark | 3.5.7 |
| Java JDK | 17 |
| Py4J | 0.10.9.7 |
| NumPy | 1.26.4 |
| Execution Mode | Local Mode |
| Spark Master | local[2] |

## 4. Project Files

- `data_processing/linear_regression.py`
- `tests/test_linear_regression.py`
- `docs/linear_regression.md`
- `requirements.txt`

## 5. Dataset

The dataset used in this task is the NYC Yellow Taxi Trip Records dataset for January 2024.

Dataset path:

`data/raw/yellow_tripdata_2024-01.parquet`

| Property | Value |
|---|---:|
| Original Rows | 2,964,624 |
| Rows After General Preprocessing | 2,824,462 |
| Columns | 19 |
| File Format | Parquet |

Additional filtering is applied during regression data preparation.

## 6. Feature and Label

| Role | Column |
|---|---|
| Feature | trip_distance |
| Label | fare_amount |

The trip distance is used as the input, and the fare amount is the value that the model predicts.

## 7. Model Equation

The Linear Regression equation is:

`y = wx + b`

Where:

- `x`: Input feature.
- `y`: Predicted value.
- `w`: Coefficient.
- `b`: Intercept.

## 8. Function Interfaces

### 8.1 prepare_regression_data()

```python
prepare_regression_data(
    df: DataFrame,
    feature_col: str,
    label_col: str
) -> DataFrame
```

This function prepares the selected columns, removes invalid values, and uses VectorAssembler to create the features column.

The returned DataFrame contains:

- features
- label

### 8.2 train_linear_regression()

```python
train_linear_regression(
    df: DataFrame
) -> tuple
```

This function trains the Linear Regression model and returns the trained model and predictions.

### 8.3 run_linear_regression()

```python
run_linear_regression(
    df: DataFrame,
    feature_col: str,
    label_col: str
) -> dict
```

This is the main function used to prepare the data, train the model, evaluate its performance, and return the results.

The returned dictionary contains:

- feature_column
- label
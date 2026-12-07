
# Cloud-Based Parallel Data Processing Service

## 1. Project Overview

The Cloud-Based Parallel Data Processing Service is an academic project designed to process and analyze large datasets using Apache Spark, parallel computing, and cloud technologies.

The project aims to provide a scalable data processing and analytics service through a cloud-based application.

## 2. Project Objectives

- Support CSV, JSON, and Parquet data formats.
- Perform automated data profiling.
- Perform data preprocessing.
- Implement parallel data processing.
- Implement Linear Regression.
- Implement K-Means Clustering.
- Perform Time Aggregation.
- Perform Correlation Analysis.
- Evaluate execution time, speedup, efficiency, and scalability.
- Integrate data processing modules with a cloud-based application.

## 3. Project Team

| Member | Responsibility |
|--------|----------------|
| Darin | Data Processing & Analytics |
| Shahd | Cloud & Application Development |

## 4. Technology Stack

### Data Processing

| Technology | Version |
|------------|---------|
| Python | 3.11.9 |
| Apache Spark / PySpark | 3.5.7 |
| Java JDK | 17 |
| Py4J | 0.10.9.7 |

### Development Tools

- Visual Studio Code
- Git
- GitHub
- Python Virtual Environment

### Cloud and Application Technologies

Pending selection and validation by the Cloud & Application Development team member.

## 5. Dataset

| Property | Value |
|----------|-------|
| Dataset | NYC Yellow Taxi Trip Records |
| Period | January 2024 |
| Format | Parquet |
| Total Records | 2,964,624 |
| Total Columns | 19 |

Official dataset source:

https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

The original dataset is not included in the Git repository.

Download the January 2024 Yellow Taxi dataset and place it at:

`data/raw/yellow_tripdata_2024-01.parquet`

## 6. Project Structure

```text
cloud-parallel-processing/
├── data/
│   ├── raw/
│   ├── processed/
│   └── samples/
├── data_processing/
│   ├── __init__.py
│   ├── spark_session.py
│   └── data_loader.py
├── docs/
├── results/
├── tests/
├── .gitignore
├── requirements.txt
└── README.md
```

Raw data, processed data, generated results, and virtual environments are excluded from Git tracking.

The cloud and application directories will be added after team coordination.

## 7. Environment Setup

### Prerequisites

- Python 3.11
- Java JDK 17
- Git

Configure JAVA_HOME to point to the installed Java JDK.

### Windows CMD Setup

Create a virtual environment:

```cmd
py -3.11 -m venv .venv
```

Activate the virtual environment:

```cmd
.venv\Scripts\activate.bat
```

Install project dependencies:

```cmd
python -m pip install -r requirements.txt
```

Configure PySpark:

```cmd
set "PYSPARK_PYTHON=%VIRTUAL_ENV%\Scripts\python.exe"
set "PYSPARK_DRIVER_PYTHON=%VIRTUAL_ENV%\Scripts\python.exe"
```

Verify installed dependencies:

```cmd
python -m pip check
```

## 8. Testing

Run the following commands from the project root.

### Spark Environment Test

```cmd
python -m tests.test_spark
```

### Parallel Processing Test

```cmd
python -m tests.test_parallel
```

### Data Loader Test

```cmd
python -m tests.test_data_loader
```

The original dataset must be downloaded before running tests that require it.

## 9. Data Processing Progress

| Mission | Local Status |
|---------|--------------|
| Environment Setup | Completed |
| Spark & PySpark Fundamentals | Completed |
| Dataset Selection & Validation | Completed |
| Data Loading | Completed |
| Data Profiling | Pending |
| Data Preprocessing | Pending |
| Linear Regression | Pending |
| K-Means Clustering | Pending |
| Time Aggregation | Pending |
| Correlation Analysis | Pending |
| Performance & Scalability | Pending |
| Documentation & Integration | Pending |

Local development progress: 4/12 missions.

Cloud integration and distributed execution have not yet been validated.

## 10. Naming Conventions

| Component | Convention |
|-----------|------------|
| Project Name | kebab-case |
| Directories | snake_case |
| Python Files | snake_case |
| Functions | snake_case |
| Variables | snake_case |
| Classes | PascalCase |
| Constants | UPPER_SNAKE_CASE |

All code identifiers must be written in English.

## 11. GitHub Collaboration

Proposed branch structure:

- main
- data-processing
- cloud-application

Team members should use separate GitHub accounts and review changes through Pull Requests.

Do not commit:

- Virtual environments.
- Large datasets.
- Temporary files.
- Passwords.
- API keys.
- Cloud credentials.

## 12. Project Constraints

- Budget: 0 USD.
- Submission Deadline: December 24, 2026.

## 13. Current Limitations

- Cloud platform selection is pending.
- Distributed execution has not been validated.
- Cloud storage integration has not been tested.
- Application integration is pending.
- Performance and scalability evaluation is pending.

## 14. Project Status

Under Development.

Last Updated: December 7, 2026.

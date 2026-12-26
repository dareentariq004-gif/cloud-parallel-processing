import json
import os
from pathlib import PurePosixPath
from uuid import uuid4

from databricks.sdk import WorkspaceClient


JOB_ID = 449887909874745

WORKSPACE_HOST = os.environ.get(
    "DATABRICKS_HOST",
    "https://dbc-895d85eb-7f7d.cloud.databricks.com",
)

INPUT_ROOT = "/Volumes/workspace/default/cloud_parallel_data/input/"
OUTPUT_ROOT = "/Volumes/workspace/default/cloud_parallel_data/output/"

SUPPORTED_OPERATIONS = {
    "Data Profiling",
    "Data Preprocessing",
    "Linear Regression",
    "K-Means Clustering",
    "Correlation Analysis",
    "Time Aggregation",
    "Run All Analytics",
}

ALLOWED_OPTION_KEYS = {
    "feature_col", "label_col", "feature_cols", "k",
    "column1", "column2", "time_col", "fare_col",
    "distance_col", "interval",
}


def validate_options(options):
    if options is None:
        return {}
    if not isinstance(options, dict) or set(options) - ALLOWED_OPTION_KEYS:
        raise ValueError("Unexpected analytics parameters.")
    for key, value in options.items():
        if key == "k":
            if type(value) is not int or not 2 <= value <= 8:
                raise ValueError("K must be between 2 and 8.")
        elif key == "feature_cols":
            if (not isinstance(value, list) or len(value) != 2 or
                len(set(map(str, value))) != 2 or
                any(not isinstance(x, str) or not x.strip() or
                    len(x) > 100 for x in value)):
                raise ValueError("Use two different valid K-Means columns.")
        elif not isinstance(value, str) or not value.strip() or len(value) > 100:
            raise ValueError(f"Invalid parameter: {key}")
    if options.get("interval", "day") not in {"hour", "day", "month"}:
        raise ValueError("Invalid time interval.")
    return options


def get_client():
    return WorkspaceClient(
        host=WORKSPACE_HOST,
        auth_type=("oauth-m2m" if __import__("os").environ.get("DATABRICKS_APP_NAME") else "external-browser"),
    )


def validate_request(input_path, operation):
    if operation not in SUPPORTED_OPERATIONS:
        raise ValueError("Unsupported analytics operation.")

    if not isinstance(input_path, str):
        raise ValueError("Invalid input path.")

    if not input_path.startswith(INPUT_ROOT):
        raise ValueError("Input must be in the project Volume.")

    filename = input_path[len(INPUT_ROOT):]

    if (
        not filename
        or "/" in filename
        or "\\" in filename
        or ".." in filename
        or PurePosixPath(filename).suffix.lower()
        not in {".csv", ".json", ".parquet"}
    ):
        raise ValueError("Invalid dataset filename.")


def submit_analytics_job(input_path, operation, request_token=None, options=None):
    validate_request(input_path, operation)
    options = validate_options(options)

    client = get_client()
    response = client.jobs.run_now(
        job_id=JOB_ID,
        notebook_params={
            "input_path": input_path,
            "operation": operation,
            "options_json": json.dumps(options, sort_keys=True),
        },
        idempotency_token=request_token or uuid4().hex,
    )

    if response.response is None or response.response.run_id is None:
        raise RuntimeError("Databricks returned no Run ID.")

    return response.response.run_id


def get_run_status(run_id):
    client = get_client()
    run = client.jobs.get_run(run_id=int(run_id))
    state = run.state

    return {
        "run_id": run.run_id,
        "lifecycle": (
            state.life_cycle_state.value
            if state and state.life_cycle_state else "UNKNOWN"
        ),
        "result": (
            state.result_state.value
            if state and state.result_state else None
        ),
        "message": (
            state.state_message if state else None
        ),
        "start_time_ms": run.start_time,
        "end_time_ms": run.end_time,
    }


def get_run_results(run_id):
    client = get_client()
    run = client.jobs.get_run(run_id=int(run_id))

    if not run.state or not run.state.result_state:
        raise RuntimeError("Job has not completed.")

    if run.state.result_state.value != "SUCCESS":
        raise RuntimeError("Job did not finish successfully.")

    tasks = run.tasks or []

    if len(tasks) != 1 or tasks[0].run_id is None:
        raise RuntimeError("Unexpected task configuration.")

    output = client.jobs.get_run_output(
        run_id=tasks[0].run_id
    )

    if output.error:
        raise RuntimeError(output.error)

    notebook_result = (
        output.notebook_output.result
        if output.notebook_output else None
    )

    if not notebook_result:
        raise RuntimeError("Notebook returned no result.")

    payload = json.loads(notebook_result)

    if payload.get("status") != "SUCCESS":
        raise RuntimeError("Invalid notebook result.")

    output_path = payload.get("output_path", "")

    if (
        not output_path.startswith(OUTPUT_ROOT)
        or not output_path.endswith(".json")
        or "/" in output_path[len(OUTPUT_ROOT):]
    ):
        raise ValueError("Unexpected cloud output path.")

    with client.files.download(output_path).contents as stream:
        summary = json.loads(stream.read().decode("utf-8"))

    if summary.get("operation") != payload.get("operation"):
        raise ValueError("Result operation mismatch.")

    return {
        "output_path": output_path,
        "summary": summary,
    }

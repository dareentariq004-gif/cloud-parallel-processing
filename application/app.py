import hashlib
import json
import streamlit as st

from application.file_validator import validate_file
from application.storage_service import upload_dataset

from application.job_service import (
    SUPPORTED_OPERATIONS,
    submit_analytics_job,
)



st.set_page_config(
    page_title="Cloud Parallel Processing",
    page_icon="☁️",
    layout="wide",
)

st.title("Cloud-Based Parallel Data Processing Service")
st.caption("Cloud & Application Development — Shahd")

st.header("1. Upload Dataset")

uploaded_file = st.file_uploader(
    "Choose a CSV, JSON, or Parquet file",
    type=["csv", "json", "parquet"],
)

if uploaded_file is not None:
    is_valid, message = validate_file(
        uploaded_file.name,
        uploaded_file.size,
    )

    if is_valid:
        st.success(message)
        st.write("File:", uploaded_file.name)
        st.write("Size:", uploaded_file.size, "bytes")

        if st.button("Upload to Cloud", type="primary"):
            try:
                with st.spinner("Uploading to Databricks..."):
                    result = upload_dataset(uploaded_file)
                st.session_state["cloud_upload_result"] = result
            except Exception as exc:
                st.error(f"Cloud upload failed: {type(exc).__name__}: {exc}")

        result = st.session_state.get("cloud_upload_result")

        if (
            result
            and result["filename"] == uploaded_file.name
            and result["sha256"]
            == hashlib.sha256(uploaded_file.getvalue()).hexdigest()
        ):
            st.success("Cloud upload and verification: PASS")
            st.code(result["remote_path"])

    else:
        st.error(message)

st.header("2. Processing Options")

operation = st.selectbox(
    "Choose Processing Operation",
    [
        "Data Profiling",
        "Data Preprocessing",
        "Linear Regression",
        "K-Means Clustering",
        "Correlation Analysis",
        "Time Aggregation",
        "Run All Analytics",
    ],
)

st.caption(
    "Spark tasks execute on Databricks. Machine learning needs a sufficiently "
    "large dataset with valid numeric columns."
)

options = {}

if operation in {"Linear Regression", "Run All Analytics"}:
    feature_col = st.text_input("Regression feature column", "trip_distance")
    label_col = st.text_input("Regression target column", "fare_amount")
    options.update(feature_col=feature_col.strip(), label_col=label_col.strip())

if operation in {"K-Means Clustering", "Run All Analytics"}:
    k_feature1 = st.text_input("K-Means feature 1", "trip_distance")
    k_feature2 = st.text_input("K-Means feature 2", "fare_amount")
    k = st.number_input("Number of clusters (k)", min_value=2,
                        max_value=8, value=3, step=1)
    options.update(feature_cols=[k_feature1.strip(), k_feature2.strip()], k=int(k))

if operation in {"Correlation Analysis", "Run All Analytics"}:
    col1 = st.text_input("Correlation column 1", "trip_distance")
    col2 = st.text_input("Correlation column 2", "fare_amount")
    options.update(column1=col1.strip(), column2=col2.strip())

if operation in {"Time Aggregation", "Run All Analytics"}:
    time_col = st.text_input("Timestamp column", "tpep_pickup_datetime")
    fare_col = st.text_input("Fare column", "fare_amount")
    distance_col = st.text_input("Distance column", "trip_distance")
    interval = st.selectbox("Time interval", ["day", "hour", "month"])
    options.update(time_col=time_col.strip(), fare_col=fare_col.strip(),
                   distance_col=distance_col.strip(), interval=interval)

options_json = json.dumps(options, sort_keys=True, ensure_ascii=False)

cloud_file = st.session_state.get("cloud_upload_result")

upload_ready = (
    uploaded_file is not None
    and isinstance(cloud_file, dict)
    and cloud_file.get("filename") == uploaded_file.name
    and cloud_file.get("sha256")
    == hashlib.sha256(uploaded_file.getvalue()).hexdigest()
)

if upload_ready:
    is_valid_again, _ = validate_file(
        uploaded_file.name,
        uploaded_file.size,
    )
    upload_ready = is_valid_again

supported = operation in SUPPORTED_OPERATIONS

request_key = (
    (cloud_file["remote_path"], operation, options_json)
    if upload_ready else None
)

already_submitted = (
    request_key is not None
    and st.session_state.get("analytics_request_key")
    == request_key
)

if not upload_ready:
    st.info("Upload and verify a dataset in cloud storage first.")

if not supported:
    st.warning("This operation is not connected to cloud Spark yet.")

if already_submitted:
    st.info("This dataset and operation were already submitted.")

run_clicked = st.button(
    "Run Processing",
    disabled=(
        not upload_ready
        or not supported
        or already_submitted
    ),
)

if run_clicked:
    try:
        # Keep the earlier token for identical old operations, so retrying
        # their original request cannot accidentally launch a second job.
        token_data = (
            "cloud-parallel-v1|" + cloud_file["remote_path"] + "|" + operation
            if not options
            else "cloud-parallel-v2|" + cloud_file["remote_path"] + "|"
                 + operation + "|" + options_json
        )

        request_token = hashlib.sha256(
            token_data.encode("utf-8")
        ).hexdigest()

        with st.spinner("Submitting Databricks Spark Job..."):
            run_id = submit_analytics_job(
                cloud_file["remote_path"],
                operation,
                request_token=request_token,
                options=options,
            )

        st.session_state["analytics_request_key"] = request_key
        st.session_state["analytics_run_id"] = run_id

        st.success("Analytics Job submitted: PASS")
        st.write("Run ID:", run_id)
        st.info("Submission succeeded; execution is not yet verified.")

    except Exception as exc:
        st.error(
            f"Job submission failed: "
            f"{type(exc).__name__}: {exc}"
        )

if already_submitted:
    st.write(
        "Submitted Run ID:",
        st.session_state.get("analytics_run_id"),
    )

from application.job_dashboard import render_job_dashboard
render_job_dashboard()

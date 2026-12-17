import streamlit as st

from application.file_validator import validate_file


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
    else:
        st.error(message)

st.header("2. Processing Options")

operation = st.selectbox(
    "Choose Processing Operation",
    [
        "Data Profiling",
        "Data Preprocessing",
        "Linear Regression",
    ],
)

st.button("Run Processing", disabled=True)

st.info(
    "Spark processing integration is not connected yet."
)

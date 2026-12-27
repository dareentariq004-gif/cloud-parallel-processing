import json
from datetime import datetime, timezone

import streamlit as st

from application.job_service import (
    JOB_ID,
    get_client,
    get_run_status,
    get_run_results,
)


def format_time(ms):
    if not ms:
        return "Not available"
    return datetime.fromtimestamp(
        ms / 1000, timezone.utc
    ).strftime("%Y-%m-%d %H:%M:%S UTC")


def enum_text(value):
    return value.value if value else "N/A"


def render_job_dashboard():
    st.header("3. Job Monitoring & History")

    if st.button("Load Job History"):
        try:
            client = get_client()
            runs = list(
                client.jobs.list_runs(job_id=JOB_ID, limit=10)
            )
            history = []

            for run in runs:
                state = run.state
                history.append({
                    "run_id": run.run_id,
                    "lifecycle": enum_text(
                        state.life_cycle_state if state else None
                    ),
                    "result": enum_text(
                        state.result_state if state else None
                    ),
                    "start": format_time(run.start_time),
                    "end": format_time(run.end_time),
                })

            st.session_state["job_history"] = history
            st.success("Job history loaded: PASS")

        except Exception as exc:
            st.error(f"History error: {exc}")

    history = st.session_state.get("job_history", [])

    if history:
        st.dataframe(history, hide_index=True)

    ids = [
        str(run["run_id"])
        for run in history
        if run["run_id"] is not None
    ]

    current = st.session_state.get("analytics_run_id")
    if current and str(current) not in ids:
        ids.insert(0, str(current))

    if not ids:
        st.info("Load job history to inspect runs.")
        return

    selected = st.selectbox("Select Run ID", ids)

    if st.button("Refresh Run Status"):
        try:
            status = get_run_status(int(selected))
            st.session_state["selected_status"] = status
        except Exception as exc:
            st.error(f"Status error: {exc}")

    status = st.session_state.get("selected_status")

    if not status or str(status["run_id"]) != selected:
        return

    st.subheader("Execution Status")
    st.write("Lifecycle:", status["lifecycle"])
    st.write("Result:", status["result"] or "Pending")
    st.write("Start:", format_time(status["start_time_ms"]))
    st.write("End:", format_time(status["end_time_ms"]))

    if status["message"]:
        st.write("Message:", status["message"])

    if status["result"] != "SUCCESS":
        if status["result"]:
            st.error("Job did not finish successfully.")
        return

    st.success("Cloud Spark Job: SUCCESS")

    if st.button("Load Cloud Results"):
        try:
            results = get_run_results(int(selected))
            st.session_state["selected_results"] = {
                "run_id": int(selected),
                "data": results,
            }
        except Exception as exc:
            st.error(f"Results error: {exc}")

    saved = st.session_state.get("selected_results")

    if not saved or str(saved["run_id"]) != selected:
        return

    results = saved["data"]
    summary = results["summary"]

    st.header("4. Analytics Results")
    st.write("Cloud output:", results["output_path"])
    st.json(summary)

    st.download_button(
        "Download Results JSON",
        data=json.dumps(
            summary, indent=2, ensure_ascii=False
        ),
        file_name=f"analytics_run_{selected}.json",
        mime="application/json",
    )

import io
import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from application import job_service as service


INPUT = service.INPUT_ROOT + "taxi.csv"


def test_valid_request():
    service.validate_request(INPUT, "Data Profiling")


def test_invalid_operation():
    with pytest.raises(ValueError, match="Unsupported"):
        service.validate_request(INPUT, "Unknown Operation")


def test_invalid_input_path():
    with pytest.raises(ValueError):
        service.validate_request("/tmp/taxi.csv", "Data Profiling")


def test_invalid_options():
    with pytest.raises(ValueError):
        service.validate_options({"k": 99})


def test_submit_job():
    client = MagicMock()
    client.jobs.run_now.return_value.response.run_id = 12345

    with patch.object(service, "get_client", return_value=client):
        result = service.submit_analytics_job(
            INPUT,
            "K-Means Clustering",
            request_token="test-token",
            options={"k": 3}
        )

    assert result == 12345
    kwargs = client.jobs.run_now.call_args.kwargs
    assert kwargs["job_id"] == service.JOB_ID
    assert kwargs["idempotency_token"] == "test-token"
    assert json.loads(
        kwargs["notebook_params"]["options_json"]
    ) == {"k": 3}


def test_submit_missing_run_id():
    client = MagicMock()
    client.jobs.run_now.return_value.response.run_id = None

    with patch.object(service, "get_client", return_value=client):
        with pytest.raises(RuntimeError, match="Run ID"):
            service.submit_analytics_job(INPUT, "Data Profiling")


def test_get_run_status():
    client = MagicMock()
    run = client.jobs.get_run.return_value
    run.run_id = 12345
    run.state.life_cycle_state.value = "TERMINATED"
    run.state.result_state.value = "SUCCESS"
    run.state.state_message = "Finished"
    run.start_time = 1000
    run.end_time = 2000

    with patch.object(service, "get_client", return_value=client):
        result = service.get_run_status(12345)

    assert result["run_id"] == 12345
    assert result["lifecycle"] == "TERMINATED"
    assert result["result"] == "SUCCESS"


def test_get_run_results():
    client = MagicMock()
    run = client.jobs.get_run.return_value
    run.state.result_state.value = "SUCCESS"
    run.tasks = [SimpleNamespace(run_id=789)]

    output_path = service.OUTPUT_ROOT + "result.json"

    payload = {
        "status": "SUCCESS",
        "operation": "Data Profiling",
        "output_path": output_path
    }

    output = client.jobs.get_run_output.return_value
    output.error = None
    output.notebook_output.result = json.dumps(payload)

    summary = {"operation": "Data Profiling", "rows": 10}

    client.files.download.return_value.contents.__enter__.return_value = (
        io.BytesIO(json.dumps(summary).encode("utf-8"))
    )

    with patch.object(service, "get_client", return_value=client):
        result = service.get_run_results(12345)

    assert result["output_path"] == output_path
    assert result["summary"] == summary


def test_reject_unfinished_job():
    client = MagicMock()
    client.jobs.get_run.return_value.state.result_state = None

    with patch.object(service, "get_client", return_value=client):
        with pytest.raises(RuntimeError, match="not completed"):
            service.get_run_results(12345)


def test_reject_unexpected_output_path():
    client = MagicMock()
    run = client.jobs.get_run.return_value
    run.state.result_state.value = "SUCCESS"
    run.tasks = [SimpleNamespace(run_id=789)]

    payload = {
        "status": "SUCCESS",
        "operation": "Data Profiling",
        "output_path": "/tmp/unsafe.json"
    }

    output = client.jobs.get_run_output.return_value
    output.error = None
    output.notebook_output.result = json.dumps(payload)

    with patch.object(service, "get_client", return_value=client):
        with pytest.raises(ValueError, match="output path"):
            service.get_run_results(12345)

    client.files.download.assert_not_called()

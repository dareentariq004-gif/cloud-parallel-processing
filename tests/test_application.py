from pathlib import Path
from unittest.mock import patch

from streamlit.testing.v1 import AppTest


def test_streamlit_application_starts():
    app_path = Path(__file__).resolve().parents[1] / "application" / "app.py"

    with (
        patch(
            "application.storage_service.WorkspaceClient"
        ) as storage_client,
        patch(
            "application.job_service.get_client"
        ) as job_client,
    ):
        app = AppTest.from_file(str(app_path), default_timeout=15)
        app.run()

        assert len(app.exception) == 0, [
            str(error.message) for error in app.exception
        ]

        assert len(app.title) >= 1

        storage_client.assert_not_called()
        job_client.assert_not_called()

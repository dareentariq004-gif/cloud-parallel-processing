import hashlib
from unittest.mock import MagicMock, patch

import pytest

from application.storage_service import upload_dataset


def make_upload(name, data):
    uploaded = MagicMock()
    uploaded.name = name
    uploaded.getvalue.return_value = data
    return uploaded


def mock_cloud(cloud_data):
    client = MagicMock()
    client.files.download.return_value.contents.__enter__.return_value.read.return_value = cloud_data
    return client


def test_valid_csv_upload():
    data = b"distance,fare\n2,15\n"
    client = mock_cloud(data)

    with patch(
        "application.storage_service.WorkspaceClient",
        return_value=client
    ):
        result = upload_dataset(make_upload("taxi.csv", data))

    assert result["filename"] == "taxi.csv"
    assert result["size_bytes"] == len(data)
    assert result["sha256"] == hashlib.sha256(data).hexdigest()
    assert result["remote_path"].endswith(".csv")
    client.files.upload.assert_called_once()
    client.files.download.assert_called_once()


def test_unsupported_file_rejected():
    uploaded = make_upload("document.txt", b"hello")

    with patch(
        "application.storage_service.WorkspaceClient"
    ) as client:
        with pytest.raises(ValueError, match="Unsupported"):
            upload_dataset(uploaded)

        client.assert_not_called()


def test_empty_file_rejected():
    uploaded = make_upload("empty.csv", b"")

    with patch(
        "application.storage_service.WorkspaceClient"
    ) as client:
        with pytest.raises(ValueError, match="empty"):
            upload_dataset(uploaded)

        client.assert_not_called()


def test_integrity_mismatch_detected():
    client = mock_cloud(b"changed data")
    uploaded = make_upload("taxi.csv", b"original data")

    with patch(
        "application.storage_service.WorkspaceClient",
        return_value=client
    ):
        with pytest.raises(RuntimeError, match="integrity"):
            upload_dataset(uploaded)


def test_filename_sanitization():
    data = b"a,b\n1,2\n"
    client = mock_cloud(data)

    with patch(
        "application.storage_service.WorkspaceClient",
        return_value=client
    ):
        result = upload_dataset(
            make_upload("../unsafe file.csv", data)
        )

    assert result["filename"] == "unsafe file.csv"
    assert "unsafe_file.csv" in result["remote_path"]
    assert ".." not in result["remote_path"]

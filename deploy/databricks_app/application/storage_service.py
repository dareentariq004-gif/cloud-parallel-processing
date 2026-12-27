import hashlib
import io
import os
import re
from pathlib import Path
from uuid import uuid4

from databricks.sdk import WorkspaceClient


WORKSPACE_HOST = os.environ.get(
    "DATABRICKS_HOST",
    "https://dbc-895d85eb-7f7d.cloud.databricks.com",
)

VOLUME_INPUT = (
    "/Volumes/workspace/default/"
    "cloud_parallel_data/input"
)

ALLOWED_EXTENSIONS = {".csv", ".json", ".parquet"}


def upload_dataset(uploaded_file):
    """Upload a dataset to Databricks and verify integrity."""

    filename = (
        uploaded_file.name
        .replace("\\", "/")
        .split("/")[-1]
    )

    extension = Path(filename).suffix.lower()

    if extension not in ALLOWED_EXTENSIONS:
        raise ValueError("Unsupported file format.")

    data = uploaded_file.getvalue()

    if not data:
        raise ValueError("The uploaded dataset is empty.")

    safe_name = re.sub(
        r"[^A-Za-z0-9_-]",
        "_",
        Path(filename).stem,
    ).strip("_")[:50] or "dataset"

    remote_name = f"{uuid4().hex}_{safe_name}{extension}"
    remote_path = f"{VOLUME_INPUT}/{remote_name}"

    client = WorkspaceClient(
        host=WORKSPACE_HOST,
        auth_type=("oauth-m2m" if __import__("os").environ.get("DATABRICKS_APP_NAME") else "external-browser"),
    )

    client.files.upload(
        remote_path,
        io.BytesIO(data),
        overwrite=False,
    )

    with client.files.download(remote_path).contents as stream:
        cloud_bytes = stream.read()

    local_hash = hashlib.sha256(data).hexdigest()
    cloud_hash = hashlib.sha256(cloud_bytes).hexdigest()

    if local_hash != cloud_hash:
        raise RuntimeError(
            "Cloud file integrity check failed."
        )

    return {
        "filename": filename,
        "remote_path": remote_path,
        "size_bytes": len(data),
        "sha256": local_hash,
    }

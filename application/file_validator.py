from pathlib import Path

ALLOWED_EXTENSIONS = {".csv", ".json", ".parquet"}


def validate_file(filename, size_bytes):
    extension = Path(filename).suffix.lower()

    if extension not in ALLOWED_EXTENSIONS:
        return False, "Unsupported file format"

    if size_bytes <= 0:
        return False, "File is empty"

    return True, "File validation passed"

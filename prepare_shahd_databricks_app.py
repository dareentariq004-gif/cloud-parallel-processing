from pathlib import Path
import ast
import re
import shutil
import subprocess
import tempfile

repo = Path(__file__).resolve().parent
source_dir = repo / "application"
target_dir = repo / "deploy" / "databricks_app"

required = [
    "app.py",
    "__init__.py",
    "file_validator.py",
    "storage_service.py",
    "job_service.py",
    "job_dashboard.py",
]

branch = subprocess.check_output(
    ["git", "-C", str(repo), "branch", "--show-current"],
    text=True
).strip()

if branch != "cloud-application":
    raise RuntimeError("Wrong Git branch: " + branch)

for name in required:
    if not (source_dir / name).is_file():
        raise RuntimeError("Missing file: " + name)

if target_dir.exists():
    raise RuntimeError(
        "Deployment directory already exists. No files overwritten."
    )

stage = Path(tempfile.mkdtemp(prefix="shahd_app_stage_"))

try:
    app_dir = stage / "application"
    app_dir.mkdir(parents=True)

    count = 0

    for src in source_dir.glob("*.py"):
        if "backup" in src.stem.lower():
            continue

        code = src.read_text(encoding="utf-8-sig")

        if src.name in ("job_service.py", "storage_service.py"):
            pattern = r'auth_type\s*=\s*(["\'])external-browser\1'

            new_auth = (
                'auth_type=("oauth-m2m" if '
                '__import__("os").environ.get("DATABRICKS_APP_NAME") '
                'else "external-browser")'
            )

            code, matches = re.subn(pattern, new_auth, code)

            if matches != 1:
                raise RuntimeError(
                    "Authentication pattern not found in " + src.name
                )

        ast.parse(code)
        compile(code, str(src), "exec")

        (app_dir / src.name).write_text(
            code, encoding="utf-8"
        )

        count += 1

    (stage / "app.yaml").write_text(
        'command: ["streamlit", "run", "application/app.py", '
        '"--server.address", "0.0.0.0", '
        '"--server.port", "$DATABRICKS_APP_PORT"]\n'
        'env:\n'
        '  - name: STREAMLIT_GATHER_USAGE_STATS\n'
        '    value: "false"\n',
        encoding="utf-8"
    )

    (stage / "requirements.txt").write_text(
        "databricks-sdk==0.178.0\n"
        "streamlit>=1.45,<2\n",
        encoding="utf-8"
    )

    (stage / "DEPLOY_NOTES.md").write_text(
        "# Databricks Apps Deployment\n\n"
        "Spark Job ID: 449887909874745\n\n"
        "Volume: workspace.default.cloud_parallel_data\n\n"
        "Configure the app service principal permissions "
        "for the Job and Volume before testing.\n",
        encoding="utf-8"
    )

    target_dir.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(stage), str(target_dir))

finally:
    if stage.exists():
        shutil.rmtree(stage)

print("DEPLOYMENT PACKAGE: PASS")
print("STREAMLIT APP YAML: PASS")
print("APP AUTH CONFIG: PASS")
print("APPLICATION FILES COPIED:", count)
print("LOCAL SOURCE FILES: UNCHANGED")
print("DEPLOYMENT FOLDER:", target_dir)
print("APP NOT YET DEPLOYED")
print("NEW SPARK JOBS STARTED: 0")

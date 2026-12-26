"""Deploy the tested self-contained Notebook. Does NOT start a Spark Job."""
import base64
from datetime import datetime, timezone
from pathlib import Path
import hashlib
import os

from databricks.sdk.service.workspace import ImportFormat, ExportFormat, Language
from application.job_service import JOB_ID, get_client

NOTEBOOK_PATH = "/Users/shahdabokwaik2004@gmail.com/cloud_parallel_analytics_job"
TASK_KEY = "run_analytics"


def main():
    repo=Path(__file__).resolve().parents[1]
    notebook=repo/'cloud'/'analytics_job.py'
    code=notebook.read_bytes()
    compile(code.decode('utf-8'),'cloud/analytics_job.py','exec')
    client=get_client()
    job=client.jobs.get(job_id=JOB_ID)
    tasks=(job.settings.tasks if job.settings else None) or []
    if (len(tasks)!=1 or tasks[0].task_key!=TASK_KEY or
        not tasks[0].notebook_task or
        tasks[0].notebook_task.notebook_path!=NOTEBOOK_PATH):
        raise RuntimeError('Job configuration differs from verified setup; no upload performed.')
    print('DATBRICKS JOB PREFLIGHT: PASS')
    export=client.workspace.export(path=NOTEBOOK_PATH,format=ExportFormat.SOURCE)
    if not export.content:
        raise RuntimeError('Unable to back up existing cloud notebook.')
    raw=base64.b64decode(export.content)
    backups=repo/'cloud_notebook_backups'
    # Store remote backup outside Git repository to prevent accidental commit.
    backups=Path(os.environ.get('TEMP') or os.environ.get('TMP') or str(Path.home()))/'shahd_cloud_notebook_backups'
    backups.mkdir(exist_ok=True,parents=True)
    path=backups/('analytics_job_before_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'.py')
    path.write_bytes(raw)
    print('CLOUD NOTEBOOK BACKUP:',path)
    client.workspace.import_(path=NOTEBOOK_PATH,
        content=base64.b64encode(code).decode('ascii'),
        format=ImportFormat.SOURCE,language=Language.PYTHON,overwrite=True)
    actual=client.workspace.export(path=NOTEBOOK_PATH,format=ExportFormat.SOURCE)
    if not actual.content:
        raise RuntimeError('Upload finished but post-upload export is empty.')
    verified=base64.b64decode(actual.content)
    if hashlib.sha256(verified).digest()!=hashlib.sha256(code).digest():
        raise RuntimeError('Post-upload content mismatch. Inspect notebook before running Spark.')
    print('CLOUD NOTEBOOK UPLOAD: PASS')
    print('REMOTE CONTENT SHA256: PASS')
    print('JOB ID:',JOB_ID)
    print('NEW SPARK JOBS STARTED: 0')


if __name__=='__main__':
    main()

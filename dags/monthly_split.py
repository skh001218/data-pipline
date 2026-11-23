"""Airflow 수동 실행에서 기존 Stage 3 월분할 worker를 호출한다."""

import json
import os
from pathlib import Path
import subprocess

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from airflow.sdk.exceptions import AirflowFailException


def _call_runner(*, lake_root, month, source_file_id, expected_run_id, split_args):
    # 수집 의존성은 작업 실행 시 프로젝트 Python에서 로드한다.
    root = Path(__file__).resolve().parents[1]
    argv = [
        str(root / ".venv/bin/python"), "-B", "-m", "ingest.stage3_monthly",
        "--lake-root", lake_root, "--month", month,
        "--source-file-id", source_file_id, "--expected-run-id", expected_run_id,
    ]
    if split_args is not None:
        argv.extend(["--split-args", *split_args])
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(root / "src")
    environment.pop("PYTHONHOME", None)
    try:
        worker = subprocess.run(argv, env=environment, stdin=subprocess.DEVNULL,
                                capture_output=True, check=True)
        result = json.loads(worker.stdout)
        if (not isinstance(result, dict) or result.get("status") not in ("already_complete", "split_complete")
                or result.get("run_id") != expected_run_id or result.get("month") != month):
            raise ValueError("월 worker 결과 식별자가 다릅니다")
    except (OSError, subprocess.SubprocessError, ValueError):
        raise AirflowFailException("별도 Stage 3 월 worker 실행 또는 결과 확인에 실패했습니다") from None
    return result


def _run_monthly_split(*, dag_run) -> dict:
    conf = dag_run.conf or {}
    if not isinstance(conf, dict):
        raise AirflowFailException("월 실행 설정은 객체여야 합니다")
    values = {name: conf.get(name) for name in ("lake_root", "month", "source_file_id", "expected_run_id")}
    if any(not isinstance(value, str) or not value.strip() for value in values.values()):
        raise AirflowFailException("월 실행에 lake_root, month, source_file_id, expected_run_id가 필요합니다")
    split_args = conf.get("split_args")
    if split_args is not None and (
        not isinstance(split_args, list) or any(not isinstance(arg, str) for arg in split_args)
    ):
        raise AirflowFailException("split_args는 CLI 문자열 목록이어야 합니다")
    return _call_runner(**values, split_args=split_args)


with DAG(
    dag_id="monthly_split",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:
    PythonOperator(
        task_id="run_month",
        python_callable=_run_monthly_split,
        retries=0,
        show_return_value_in_logs=False,
    )

"""Airflow의 UTC 날짜 구간으로 Stage 3 일별 게시 흐름을 실행한다."""

from datetime import date, datetime, time, timedelta
from pathlib import Path
import json
import logging
import os
import subprocess

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, CronDataIntervalTimetable
from airflow.sdk.exceptions import AirflowFailException


def _processed_date(start: datetime | None, end: datetime | None) -> date:
    # 자정부터 다음 자정까지의 UTC 구간 시작일이 처리일이다.
    if (
        start is None
        or end is None
        or start.utcoffset() != timedelta(0)
        or end.utcoffset() != timedelta(0)
        or start.time() != time.min
        or end - start != timedelta(days=1)
    ):
        raise AirflowFailException("daily_batch에는 UTC 자정부터 다음 자정까지의 구간이 필요합니다.")
    return start.date()


def _required_text(conf: dict, key: str) -> str:
    value = conf.get(key)
    if not isinstance(value, str) or not value.strip():
        raise AirflowFailException(f"dag_run.conf에 {key} 문자열이 필요합니다.")
    return value


def _range_end_date(value: str) -> date:
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        pass
    else:
        if parsed.isoformat() == value:
            return parsed
    raise AirflowFailException("dag_run.conf의 range_end_date는 YYYY-MM-DD 형식이어야 합니다.")


def _call_runner(*, lake_root, output_dir, run_id, processed_date, range_end_date):
    """dbt는 기존 프로젝트 Python에서 실행해 Airflow 의존성과 섞지 않는다."""
    root = Path(__file__).resolve().parents[1]
    argv = [str(root / ".venv/bin/python"), "-B", "-m", "ingest.stage3_day_run",
            "--lake-root", str(lake_root), "--output-dir", str(output_dir), "--run-id", run_id,
            "--processed-date", processed_date.isoformat(), "--range-end-date", range_end_date.isoformat()]
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(root / "src")
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment.pop("PYTHONHOME", None)
    child = subprocess.Popen(argv, env=environment, stdin=subprocess.DEVNULL,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        child.communicate()
    except BaseException:
        # 실행 예외에서도 회수 확인 전 다음 날짜로 가지 않고 kill/retry하지 않는다.
        child.wait()
        raise
    code = child.wait()
    logging.getLogger(__name__).info("Stage3 worker pid=%s reaped returncode=%s", child.pid, code)
    if code != 0:
        raise AirflowFailException("별도 Stage 3 worker 실패; 영수증 보존, 자동 재시도 없음")
    try:
        receipt = json.loads((output_dir / "receipt.json").read_text())
        if (receipt["run_id"] != run_id or receipt["processed_date"] != processed_date.isoformat()
                or receipt["range_end_date"] != range_end_date.isoformat()):
            raise ValueError("worker 영수증 식별 불일치")
    except Exception:
        raise AirflowFailException("worker 영수증을 확인할 수 없습니다; HOLD") from None
    return receipt


def _run_daily_batch(*, dag_run, data_interval_start=None, data_interval_end=None) -> dict:
    processed_date = _processed_date(data_interval_start, data_interval_end)
    # 각 실행의 승인 입력은 호출자가 dag_run.conf로 전달한다.
    conf = dag_run.conf or {}
    run_id = _required_text(conf, "run_id")
    lake_root = Path(_required_text(conf, "lake_root"))
    output_dir = Path(_required_text(conf, "output_dir"))
    # 적재 범위의 끝을 처리일이나 스케줄에서 추정하지 않는다.
    range_end_date = _range_end_date(_required_text(conf, "range_end_date"))

    # DAG import에 데이터 처리 라이브러리나 접속 설정을 로드하지 않는다.
    receipt = _call_runner(
        lake_root=lake_root,
        output_dir=output_dir,
        run_id=run_id,
        processed_date=processed_date,
        range_end_date=range_end_date,
    )
    # 게시가 완료되어야 다음 날짜가 이전 태스크의 성공을 전제로 진행할 수 있다.
    status = receipt["status"]
    if status != "published":
        raise AirflowFailException(f"daily_batch 게시 미완료 ({status})")
    return receipt


with DAG(
    dag_id="daily_batch",
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2019, 10, 1, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    is_paused_upon_creation=True,
) as dag:
    PythonOperator(
        task_id="run_day",
        python_callable=_run_daily_batch,
        depends_on_past=True,
        ignore_first_depends_on_past=True,
        retries=0,
        show_return_value_in_logs=False,
    )

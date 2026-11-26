"""Airflow의 UTC 날짜 구간으로 Stage 3 일별 게시 흐름을 실행한다."""

from datetime import date, datetime, time, timedelta
from pathlib import Path
import json
import logging
import os
import subprocess
import re
import signal
import hashlib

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



def _reuse_silver_options(receipt, digest, prior):
    """공개 영수증의 참조 형식만 검사하고 내용 검증은 worker에 맡긴다."""
    if receipt is None and digest is None:
        return {}
    if (not isinstance(receipt, (str, Path)) or not str(receipt)
            or not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None
            or not isinstance(prior, str) or not prior.strip()):
        raise AirflowFailException("reuse 영수증·소문자 SHA256 쌍과 명시 prior가 필요합니다; HOLD")
    path = Path(receipt)
    if (not path.is_absolute() or ".." in path.parts or str(path) != str(receipt)
            or ".env" in str(path).lower()
            or path.name != "receipt.json" or path.parent.name != prior):
        raise AirflowFailException("reuse 영수증 절대경로 또는 prior 결속이 올바르지 않습니다; HOLD")
    # 내용을 읽거나 링크를 해석하지 않고 각 경로 구성요소의 링크 여부만 확인한다.
    try:
        if any(part.is_symlink() for part in (path, *path.parents)):
            raise AirflowFailException("reuse 영수증 경로에 symlink가 있습니다; HOLD")
    except OSError:
        raise AirflowFailException("reuse 영수증 경로의 symlink 여부를 확인할 수 없습니다; HOLD") from None
    return {"reuse_silver_receipt": path, "reuse_silver_receipt_sha256": digest}

def _prepared_silver_options(reference, digest, reuse_receipt=None, reuse_digest=None, prior=None,
                             prepared_silver_catalog=False):
    """완료 후보 참조의 공개 경로·pin·배타 모드를 worker 실행 전에 확인한다."""
    if type(prepared_silver_catalog) is not bool or (prepared_silver_catalog and reference is None and digest is None):
        raise AirflowFailException("catalog에는 명시 bool과 완료 후보 참조가 필요합니다; HOLD")
    if reference is None and digest is None:
        return {}
    if (not isinstance(reference, (str, Path)) or not str(reference)
            or not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None
            or reuse_receipt is not None or reuse_digest is not None or prior is not None):
        raise AirflowFailException("완료 후보 참조·SHA256 쌍과 독립 모드가 필요합니다; HOLD")
    path = Path(reference)
    if (not path.is_absolute() or ".." in path.parts or str(path) != str(reference)
            or ".env" in str(path).lower() or path.suffix != ".json"):
        raise AirflowFailException("완료 후보 참조는 절대 공개 JSON 경로여야 합니다; HOLD")
    try:
        if any(part.is_symlink() for part in (path, *path.parents)):
            raise AirflowFailException("완료 후보 참조에 symlink가 있습니다; HOLD")
    except OSError:
        raise AirflowFailException("완료 후보 참조 경로를 확인할 수 없습니다; HOLD") from None
    options = {"prepared_silver_reference": path, "prepared_silver_reference_sha256": digest}
    if prepared_silver_catalog:
        options["prepared_silver_catalog"] = True
    return options


def _call_runner(
    *, lake_root, output_dir, run_id, processed_date, range_end_date, equivalence_prior_run=None,
    reuse_silver_receipt: Path | None = None, reuse_silver_receipt_sha256: str | None = None,
    prepared_silver_reference: Path | None = None, prepared_silver_reference_sha256: str | None = None,
    prepared_silver_catalog: bool = False,
):
    """dbt는 기존 프로젝트 Python에서 실행해 Airflow 의존성과 섞지 않는다."""
    prepared_options = _prepared_silver_options(
        prepared_silver_reference, prepared_silver_reference_sha256,
        reuse_silver_receipt, reuse_silver_receipt_sha256, equivalence_prior_run, prepared_silver_catalog)
    reuse_options = _reuse_silver_options(
        reuse_silver_receipt, reuse_silver_receipt_sha256, equivalence_prior_run)
    # 검증된 controller 환경만 받으며 conf/태스크 인자로 런타임을 교체하지 않는다.
    worker_value = os.environ.get("ELP_STAGE3_WORKER_PYTHON")
    source_value = os.environ.get("ELP_STAGE3_WORKER_SOURCE_ROOT")
    if not isinstance(worker_value, str) or not worker_value or not isinstance(source_value, str) or not source_value:
        raise AirflowFailException("명시 worker/source 결속이 없습니다; HOLD")
    worker, root = Path(worker_value), Path(source_value)
    if (not worker.is_absolute() or not root.is_absolute()
            or '..' in worker.parts or '..' in root.parts
            or str(worker) != worker_value or str(root) != source_value
            or not worker.is_file() or not worker.stat().st_mode & 0o111
            or not (root / "src").is_dir()):
        raise AirflowFailException("worker/source 결속이 올바르지 않습니다; HOLD")
    argv = [str(worker), "-B", "-m", "ingest.stage3_day_run",
            "--lake-root", str(lake_root), "--output-dir", str(output_dir), "--run-id", run_id,
            "--processed-date", processed_date.isoformat(), "--range-end-date", range_end_date.isoformat()]
    if equivalence_prior_run is not None:
        argv.extend(["--equivalence-prior-run", equivalence_prior_run])
    if reuse_options:
        argv.extend(["--reuse-silver-receipt", str(reuse_options["reuse_silver_receipt"]),
                     "--reuse-silver-receipt-sha256", reuse_options["reuse_silver_receipt_sha256"]])
    if prepared_options:
        argv.extend(["--prepared-silver-reference", str(prepared_options["prepared_silver_reference"]),
                     "--prepared-silver-reference-sha256", prepared_options["prepared_silver_reference_sha256"]])
    if prepared_options.get("prepared_silver_catalog", False):
        argv.append("--prepared-silver-catalog")
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(root / "src")
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment.pop("PYTHONHOME", None)
    environment["PGAPPNAME"] = "elp_s3_" + hashlib.sha256(run_id.encode("ascii")).hexdigest()[:16] + "_worker"
    child = subprocess.Popen(argv, env=environment, stdin=subprocess.DEVNULL,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             start_new_session=True)
    try:
        # 7200초 태스크 예산 안에 취소와 회수 여유를 남긴다.
        child.communicate(timeout=6900)
    except BaseException as error:
        # 새 worker 세션의 자손에게만 정상 취소를 요청한다. 공유 PG/기존 서비스는 건드리지 않는다.
        try:
            os.killpg(child.pid, signal.SIGINT)
        except ProcessLookupError:
            pass
        try:
            child.communicate(timeout=180)
        except subprocess.TimeoutExpired:
            logging.getLogger(__name__).info("025 worker pid=%s child_reaped=False cancellation=SIGINT HOLD", child.pid)
            raise AirflowFailException("025 worker 취소 후 유한 시간 내 회수 미확인; HOLD") from None
        logging.getLogger(__name__).info("025 worker pid=%s child_reaped=True cancellation=SIGINT returncode=%s", child.pid, child.returncode)
        if isinstance(error, subprocess.TimeoutExpired):
            raise AirflowFailException("025 worker 일별 client 예산 초과; 회수 완료, HOLD") from None
        raise
    code = child.wait(timeout=1)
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


def _mapped_input(conf, params, day):
    """명시 날짜 매핑만 사용하고 ID·루트·출력의 범위를 검증한다."""
    if any(name in conf for name in ("run_id", "lake_root", "output_dir", "range_end_date")):
        # 기존 단일 날짜 수동 입력은 유지하며 비교 버전은 날짜별 행에서만 받는다.
        return {key: value for key, value in conf.items() if key != "equivalence_prior_run"}
    mapping = conf.get("daily_inputs", (params or {}).get("daily_inputs", {}))
    if not isinstance(mapping, dict):
        raise AirflowFailException("daily_inputs는 날짜별 객체여야 합니다.")
    roots, outputs, identifiers = set(), set(), set()
    for key, row in mapping.items():
        try:
            mapped_day = date.fromisoformat(key)
        except (ValueError, TypeError):
            raise AirflowFailException("daily_inputs 날짜가 올바르지 않습니다.") from None
        if key != mapped_day.isoformat() or not date(2019,10,2) <= mapped_day <= date(2019,10,31):
            raise AirflowFailException("daily_inputs 날짜가 승인 범위 밖입니다.")
        if not isinstance(row, dict):
            raise AirflowFailException("daily_inputs의 입력 객체가 올바르지 않습니다.")
        values = {name:_required_text(row,name) for name in ("run_id","lake_root","output_dir","range_end_date")}
        pattern = rf"stage3-d{mapped_day:%Y%m%d}-[0-9]{{3}}"
        if not re.fullmatch(pattern, values["run_id"]) or values["run_id"].endswith("-000"):
            raise AirflowFailException("날짜별 run_id가 명시 규칙과 다릅니다.")
        if values["range_end_date"] != "2019-10-31":
            raise AirflowFailException("range_end_date는 2019-10-31이어야 합니다.")
        root, output = Path(values["lake_root"]), Path(values["output_dir"])
        if not root.is_absolute() or not output.is_absolute() or output == root:
            raise AirflowFailException("고정 루트와 전용 출력의 절대경로가 필요합니다.")
        roots.add(str(root))
        if values["run_id"] in identifiers or str(output) in outputs:
            raise AirflowFailException("날짜별 run_id 또는 output_dir가 중복입니다.")
        identifiers.add(values["run_id"]); outputs.add(str(output))
    if len(roots) > 1 or day.isoformat() not in mapping:
        raise AirflowFailException("고정 lake 루트가 다르거나 해당 날짜 입력이 없습니다.")
    return mapping[day.isoformat()]


def _run_daily_batch(*, dag_run, data_interval_start=None, data_interval_end=None, params=None) -> dict:
    processed_date = _processed_date(data_interval_start, data_interval_end)
    if not date(2019,10,2) <= processed_date <= date(2019,10,31):
        raise AirflowFailException("처리일이 승인된 S3 날짜 범위 밖입니다.")
    # 각 실행의 승인 입력은 호출자가 dag_run.conf로 전달한다.
    conf = _mapped_input(dag_run.conf or {}, params, processed_date)
    run_id = _required_text(conf, "run_id")
    lake_root = Path(_required_text(conf, "lake_root"))
    output_dir = Path(_required_text(conf, "output_dir"))
    # 적재 범위의 끝을 처리일이나 스케줄에서 추정하지 않는다.
    range_end_date = _range_end_date(_required_text(conf, "range_end_date"))
    if range_end_date != date(2019,10,31):
        raise AirflowFailException("range_end_date는 2019-10-31이어야 합니다.")

    worker_options = {}
    if any(key in conf for key in ("prepared_silver_reference", "prepared_silver_reference_sha256", "prepared_silver_catalog")):
        worker_options.update(_prepared_silver_options(
            _required_text(conf, "prepared_silver_reference"),
            _required_text(conf, "prepared_silver_reference_sha256"),
            conf.get("reuse_silver_receipt"), conf.get("reuse_silver_receipt_sha256"),
            conf.get("equivalence_prior_run"),
            conf.get("prepared_silver_catalog", False),
        ))
    if conf.get("equivalence_prior_run") is not None:
        worker_options["equivalence_prior_run"] = _required_text(conf, "equivalence_prior_run")
    if "reuse_silver_receipt" in conf or "reuse_silver_receipt_sha256" in conf:
        worker_options.update(_reuse_silver_options(
            _required_text(conf, "reuse_silver_receipt"),
            _required_text(conf, "reuse_silver_receipt_sha256"),
            worker_options.get("equivalence_prior_run"),
        ))

    # DAG import에 데이터 처리 라이브러리나 접속 설정을 로드하지 않는다.
    receipt = _call_runner(
        lake_root=lake_root,
        output_dir=output_dir,
        run_id=run_id,
        processed_date=processed_date,
        range_end_date=range_end_date,
        **worker_options,
    )
    # 게시가 완료되어야 다음 날짜가 이전 태스크의 성공을 전제로 진행할 수 있다.
    status = receipt["status"]
    if status != "published":
        raise AirflowFailException(f"daily_batch 게시 미완료 ({status})")
    return receipt


def _declared_inputs():
    """배포 설정으로 명시한 날짜 JSON만 읽고 데이터에서 실행값을 추정하지 않는다."""
    try:
        mapping = json.loads(os.environ.get("ELP_STAGE3_DAILY_INPUTS_JSON", "{}"))
        if not isinstance(mapping, dict):
            raise ValueError("날짜 객체 필요")
        return mapping
    except (ValueError, TypeError):
        raise AirflowFailException("명시 daily_inputs JSON 설정이 올바르지 않습니다.") from None


with DAG(
    dag_id="daily_batch",
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2019, 10, 2, tz="UTC"),
    end_date=pendulum.datetime(2019, 10, 31, tz="UTC"),
    params={"daily_inputs": _declared_inputs()},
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
        execution_timeout=timedelta(seconds=7200),
        show_return_value_in_logs=False,
    )

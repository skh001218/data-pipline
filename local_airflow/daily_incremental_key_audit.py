"""Explicit-load Airflow candidate; keep outside the operational DAG directory."""
import logging
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from airflow.sdk.exceptions import AirflowFailException

from generalization.incremental_raw_confirmation import LocalDayKeyAudit, SyntheticIncrementalCapture
from generalization.source_v2.confirmed_incremental import confirm_incremental_from_yaml
from generalization.source_v2.daily_incremental_key_audit import closed_utc_day, run_daily_incremental_key_audit


# This declaration is validation-only; no connector or secret resolver is invoked.
_SYNTHETIC_YAML = b"""contract_version: 2
source_id: fixture_daily
connection: {kind: postgres, secret_ref: FIXTURE_UNUSED, read_from: replica_or_cdc}
tables:
  app_events: {role: event_stream, key: event_id, time: created_at, capture: incremental, overlap_minutes: 15}
"""


def _run_synthetic_task(*, data_interval_start: datetime | None = None,
                        data_interval_end: datetime | None = None, dag_run=None) -> None:
    """Use only an ephemeral synthetic store and local count-only notifications."""
    run_after = getattr(dag_run, 'run_after', None)
    try:
        day = closed_utc_day(data_interval_start, data_interval_end, run_after)
        if day < date(1970, 1, 1):
            raise ValueError('daily_incremental_interval_unconfirmed')
        day_start_us = (day - date(1970, 1, 1)).days * 86_400_000_000
        seen: dict[str, object] = dict(event_id='synthetic-seen', created_at=day_start_us + 1, data_origin='synthetic')
        late: dict[str, object] = dict(event_id='synthetic-late', created_at=day_start_us, data_origin='synthetic')
        log = logging.getLogger(__name__)

        def keys(selected: date) -> tuple[str, ...]:
            if selected != day:
                raise ValueError('daily_incremental_fixture_day_mismatch')
            return ('synthetic-seen', 'synthetic-late')

        def reread(selected: date) -> list[dict[str, object]]:
            if selected != day:
                raise ValueError('daily_incremental_fixture_day_mismatch')
            return [seen, late]

        def notify(alert: LocalDayKeyAudit) -> None:
            log.warning('daily_incremental_missing day=%s count=%d', alert.day, len(alert.comparison.missing))

        # The demonstration has no configured input path and cannot touch a production store.
        with TemporaryDirectory(prefix='daily-incremental-fixture-') as temp:
            root = Path(temp) / 'capture'
            capture = SyntheticIncrementalCapture(root, watermark_us=day_start_us)
            confirm_incremental_from_yaml(capture, _SYNTHETIC_YAML, table='app_events',
                                          visible=[seen], cut_us=day_start_us + 86_400_000_000)
            run_daily_incremental_key_audit(
                SyntheticIncrementalCapture.reopen(root), _SYNTHETIC_YAML, table='app_events',
                data_interval_start=data_interval_start, data_interval_end=data_interval_end,
                run_after=run_after, source_keys_for_day=keys, notify=notify, reread_day=reread,
            )
    except (ValueError, OSError) as exc:
        raise AirflowFailException(str(exc)) from None


# No schedule, no registration in dags/, and no automatic retry or payload XCom.
with DAG(dag_id='local_daily_incremental_key_audit', schedule=None, catchup=False,
         is_paused_upon_creation=True, max_active_runs=1) as dag:
    PythonOperator(task_id='audit_closed_utc_day', python_callable=_run_synthetic_task,
                   retries=0, do_xcom_push=False)

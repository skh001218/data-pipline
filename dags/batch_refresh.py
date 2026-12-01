"""Ten-minute batch refresh. Workers supply the stage backend."""
import json
import os
from importlib import import_module

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, CronDataIntervalTimetable
from airflow.sdk.exceptions import AirflowFailException

APPROVED_CDC_SILVER_BACKEND = "generalization.b2_approved_cdc_silver"
OWNED_CDC_ENV = "ELP_BATCH_REFRESH_OWNED_CDC"

STAGES = (
    "extract",
    "commit_bronze",
    "refresh_silver",
    "compute_impact",
    "refresh_gold",
    "check_quality",
    "publish",
)


def _run_stage(stage, previous, dag_run, data_interval_start=None, data_interval_end=None,
               owned_cdc_settings=None, ti=None):
    """Pass worker-owned refs through XCom and require a positive quality result."""
    if stage == "publish" and (previous is None or previous.get("passed") is not True):
        raise AirflowFailException("A passed quality check is required to publish Gold")
    backend_name = os.environ.get("ELP_BATCH_REFRESH_BACKEND")
    if not backend_name:
        raise AirflowFailException("ELP_BATCH_REFRESH_BACKEND is required on the worker")
    backend = import_module(backend_name)
    extra = {}
    if backend_name == APPROVED_CDC_SILVER_BACKEND:
        if not owned_cdc_settings or os.environ.get(OWNED_CDC_ENV) != owned_cdc_settings:
            raise AirflowFailException("Approved CDC Silver requires the DAG's owned CDC settings")
        extra = {"settings": owned_cdc_settings,
                 "receipt": ti.xcom_pull(task_ids="collect_owned_cdc", include_prior_dates=False)}
    result = backend.run_stage(
        stage,
        dag_id=dag_run.dag_id,
        run_id=dag_run.run_id,
        data_interval_start=data_interval_start,
        data_interval_end=data_interval_end,
        previous=previous,
        **extra,
    )
    if not isinstance(result, dict) or not isinstance(result.get("ref"), str) or not result["ref"]:
        raise AirflowFailException(f"{stage} must return a nonempty string reference")
    json.dumps(result, allow_nan=False)
    if stage == "check_quality" and result.get("passed") is not True:
        raise AirflowFailException("Batch refresh quality check failed")
    return result


def _collect_owned_cdc(settings, dag_run):
    if not settings or os.environ.get(OWNED_CDC_ENV) != settings:
        raise AirflowFailException("Owned CDC settings differ between the DAG and worker")
    from generalization.b2_cdc_ctl import collect_owned

    return collect_owned(settings, dag_id=dag_run.dag_id, run_id=dag_run.run_id)


with DAG(
    dag_id="batch_refresh",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=CronDataIntervalTimetable("*/10 * * * *", timezone="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 0},
) as dag:
    settings = os.environ.get(OWNED_CDC_ENV)
    if settings is not None:
        cdc = PythonOperator(
            task_id="collect_owned_cdc",
            python_callable=_collect_owned_cdc,
            op_kwargs={"settings": settings},
            show_return_value_in_logs=False,
        )
    previous = None
    for stage in STAGES:
        task = PythonOperator(
            task_id=stage,
            python_callable=_run_stage,
            op_kwargs={"stage": stage, "previous": None if previous is None else previous.output,
                       "owned_cdc_settings": settings},
            show_return_value_in_logs=False,
        )
        if stage == "extract" and settings is not None:
            cdc >> task
        previous = task

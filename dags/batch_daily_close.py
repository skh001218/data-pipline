"""Daily reconciliation of the B5 batch source, Bronze and Gold."""

import os

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, CronDataIntervalTimetable


def _run_daily_close(dag_run, data_interval_start, data_interval_end):
    from generalization.b5_batch_ctl import LINKED_RUNTIME

    if os.environ.get("ELP_BATCH_REFRESH_RUNTIME") == LINKED_RUNTIME:
        from generalization.b5_batch_daily_ctl import run_daily_close
    else:
        from generalization.b5_batch_daily_close import run_daily_close

    return run_daily_close(
        dag_id=dag_run.dag_id, run_id=dag_run.run_id,
        data_interval_start=data_interval_start, data_interval_end=data_interval_end,
    )


with DAG(
    dag_id="batch_daily_close",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 0},
) as dag:
    PythonOperator(
        task_id="reconcile_and_close",
        python_callable=_run_daily_close,
        show_return_value_in_logs=False,
    )

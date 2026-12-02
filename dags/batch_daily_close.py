"""Daily reconciliation of the B5 batch source, Bronze and Gold."""

import os

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.date_time import DateTimeSensor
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


def _run_realtime_close(data_interval_start, data_interval_end):
    from ingest.realtime_b5_bridge import run_realtime_close

    return run_realtime_close(
        os.environ["ELP_R5_CLOSE_ROOT"],
        data_interval_start=data_interval_start,
        data_interval_end=data_interval_end,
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
    reconcile = PythonOperator(
        task_id="reconcile_and_close",
        python_callable=_run_daily_close,
        show_return_value_in_logs=False,
    )
    if os.environ.get("ELP_R5_CLOSE_ROOT"):
        # Keep B5 at midnight; defer the opt-in R5 close until its own cutoff.
        wait_for_r5 = DateTimeSensor(
            task_id="wait_for_realtime_cutoff",
            target_time="{{ data_interval_end.add(hours=1).isoformat() }}",
            mode="reschedule",
            poke_interval=60,
        )
        close_realtime = PythonOperator(
            task_id="close_realtime_day",
            python_callable=_run_realtime_close,
            show_return_value_in_logs=False,
        )
        reconcile >> wait_for_r5
        wait_for_r5 >> close_realtime

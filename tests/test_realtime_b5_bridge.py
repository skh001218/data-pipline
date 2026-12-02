import importlib.util
import json
import runpy
import sys
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from ingest import realtime_b5_bridge as bridge
from ingest.realtime_batch_daily_close import read_silver
from ingest.realtime_close_store import day_start_ms, prepare_final

REPO = Path(__file__).resolve().parents[1]
START = datetime(2026, 12, 1, tzinfo=UTC)
END = START + timedelta(days=1)
EARLIEST = END + timedelta(hours=1)
DAY = START.date()


@pytest.fixture
def close_root(tmp_path, monkeypatch):
    root = tmp_path / "state"
    root.mkdir(mode=0o700)
    helper = REPO / "src/generalization/source_v2/refresh_overlap.py"
    (root / helper.name).write_bytes(helper.read_bytes())
    monkeypatch.setattr(bridge, "_utc_now", lambda: EARLIEST)
    return root


@pytest.mark.parametrize("airflow_datetime", [False, True])
def test_closes_utc_start_date_at_cutoff_with_pinned_helper(close_root, monkeypatch, airflow_datetime):
    timestamp = day_start_ms(DAY)
    row = {
        "event_id": "a" * 64, "event_ts": timestamp, "event_type": "purchase",
        "user_key": "example", "product_id": 7, "category_top": None, "price": "12.10",
        "received_at": timestamp + 1_000_000, "offset": 3, "classification": "late",
    }
    (close_root / f"{DAY}.bronze.json").write_text(json.dumps([row]))
    lock_path = close_root / f"batch_daily_close_{DAY:%Y_%m_%d}.lock"
    published = []

    class MemoryStore:
        def __init__(self, endpoint, *, user):
            assert (endpoint, user) == ("http://127.0.0.1:18123", "rt_local")

        def read_day(self, day):
            assert day == DAY
            assert lock_path.is_file()
            return published

        def publish_day(self, day, rows):
            assert day == DAY
            published[:] = prepare_final(day, rows)

    monkeypatch.setattr(bridge, "CloseStore", MemoryStore)
    local_zone = timezone(timedelta(hours=-5))
    start, end = START.astimezone(local_zone), END.astimezone(local_zone)
    if airflow_datetime:
        pendulum = pytest.importorskip("pendulum")
        start, end = pendulum.instance(start), pendulum.instance(end)
    result = bridge.run_realtime_close(
        close_root, data_interval_start=start, data_interval_end=end,
    )

    assert result == {"date": str(DAY), "silver_rows": 1, "final_rows": 4, "differences": 4}
    assert read_silver(close_root, DAY) == (row,)
    assert len(published) == 4


@pytest.mark.parametrize(("start", "end"), [
    (None, END),
    (START, None),
    (START.replace(tzinfo=None), END),
    (START + timedelta(hours=1), END + timedelta(hours=1)),
    (START, START),
    (START, END + timedelta(microseconds=1)),
])
def test_rejects_invalid_intervals_before_touching_state(tmp_path, start, end):
    with pytest.raises(ValueError, match="full midnight-to-midnight UTC interval"):
        bridge.run_realtime_close(tmp_path / "absent", data_interval_start=start, data_interval_end=end)


def test_rejects_early_execution_before_touching_state(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, "_utc_now", lambda: EARLIEST - timedelta(microseconds=1))
    with pytest.raises(RuntimeError, match="eligible at 2026-12-02T01:00:00"):
        bridge.run_realtime_close(tmp_path / "absent", data_interval_start=START, data_interval_end=END)


def test_rejects_nonprivate_or_symlink_root(close_root):
    link = close_root.parent / "link"
    link.symlink_to(close_root, target_is_directory=True)
    with pytest.raises(ValueError, match="private local fixture root"):
        bridge.run_realtime_close(link, data_interval_start=START, data_interval_end=END)
    close_root.chmod(0o755)
    with pytest.raises(ValueError, match="private local fixture root"):
        bridge.run_realtime_close(close_root, data_interval_start=START, data_interval_end=END)


def test_rejects_tampered_helper_before_execution(close_root):
    (close_root / "refresh_overlap.py").write_text("raise AssertionError('helper ran')\n")
    with pytest.raises(ValueError, match="does not match the verified source"):
        bridge.run_realtime_close(close_root, data_interval_start=START, data_interval_end=END)
    assert {path.name for path in close_root.iterdir()} == {"refresh_overlap.py"}


@pytest.fixture
def load_dag(monkeypatch):
    if importlib.util.find_spec("airflow") is None:
        # Inject just the imported surface when Airflow is absent from the runner.
        class DAG:
            def __init__(self, *, schedule, **kwargs):
                self.timetable = schedule
                self.task_dict = {}

            def __enter__(self):
                nonlocal active_dag
                active_dag = self
                return self

            def __exit__(self, *exc):
                pass

        class PythonOperator:
            def __init__(self, *, task_id, python_callable, trigger_rule="all_success", **kwargs):
                self.task_id = task_id
                self.python_callable = python_callable
                self.trigger_rule = trigger_rule
                self.upstream_task_ids = set()
                active_dag.task_dict[task_id] = self

            def __rshift__(self, downstream):
                downstream.upstream_task_ids.add(self.task_id)

        class DateTimeSensor(PythonOperator):
            def __init__(self, *, target_time, mode, **kwargs):
                self.target_time = target_time
                self.mode = mode
                super().__init__(python_callable=None, **kwargs)

        active_dag = None
        monkeypatch.setitem(sys.modules, "pendulum", SimpleNamespace(datetime=lambda *args, tz: START))
        monkeypatch.setitem(sys.modules, "airflow.sdk", SimpleNamespace(
            DAG=DAG, CronDataIntervalTimetable=lambda cron, *, timezone: SimpleNamespace(summary=cron),
        ))
        monkeypatch.setitem(sys.modules, "airflow.providers.standard.operators.python",
                            SimpleNamespace(PythonOperator=PythonOperator))
        monkeypatch.setitem(sys.modules, "airflow.providers.standard.sensors.date_time",
                            SimpleNamespace(DateTimeSensor=DateTimeSensor))

    return lambda: runpy.run_path(str(REPO / "dags/batch_daily_close.py"))["dag"]


def test_tracked_dag_opt_in_after_success(load_dag, tmp_path, monkeypatch):
    def cron(dag):
        if hasattr(dag.timetable, "summary"):
            return dag.timetable.summary
        from airflow.serialization.encoders import coerce_to_core_timetable

        return coerce_to_core_timetable(dag.timetable).summary

    monkeypatch.delenv("ELP_R5_CLOSE_ROOT", raising=False)
    default = load_dag()
    assert cron(default) == "0 0 * * *"
    assert set(default.task_dict) == {"reconcile_and_close"}

    monkeypatch.setenv("ELP_R5_CLOSE_ROOT", str(tmp_path))
    enabled = load_dag()
    assert cron(enabled) == cron(default)
    assert set(enabled.task_dict) == {"reconcile_and_close", "wait_for_realtime_cutoff", "close_realtime_day"}
    cutoff = enabled.task_dict["wait_for_realtime_cutoff"]
    assert cutoff.upstream_task_ids == {"reconcile_and_close"}
    assert cutoff.mode == "reschedule"
    if hasattr(cutoff, "render_template_fields"):
        import pendulum

        cutoff.render_template_fields({"data_interval_end": pendulum.instance(END)})
        assert datetime.fromisoformat(cutoff.target_time) == END + timedelta(hours=1)
    post_close = enabled.task_dict["close_realtime_day"]
    assert post_close.upstream_task_ids == {"wait_for_realtime_cutoff"}
    assert post_close.trigger_rule == "all_success"

    def close(root, *, data_interval_start, data_interval_end):
        assert (root, data_interval_start, data_interval_end) == (str(tmp_path), START, END)
        return {"date": str(DAY)}

    monkeypatch.setattr(bridge, "run_realtime_close", close)
    assert post_close.python_callable(data_interval_start=START, data_interval_end=END) == {"date": str(DAY)}

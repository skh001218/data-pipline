"""DAY-M1의 수집 실패 뒤 자식 회수를 실제 dbt 없이 확인한다."""
from types import SimpleNamespace
from unittest.mock import Mock
import io

import pytest

from ingest import stage2_day_run as day_run


def test_capture_failure_still_waits_for_started_child(monkeypatch, tmp_path):
    """selector 오류로 수집이 중단돼도 생성된 자식을 한 번 회수한다."""
    child = SimpleNamespace(
        pid=4123, stdout=io.BytesIO(), stderr=io.BytesIO(),
        wait=Mock(return_value=0), returncode=0,
    )
    selector = Mock()
    selector.__enter__ = Mock(return_value=selector)
    selector.__exit__ = Mock(return_value=False)
    selector.register.side_effect = OSError("synthetic capture failure")
    monkeypatch.setattr(day_run.subprocess, "Popen", Mock(return_value=child))
    monkeypatch.setattr(day_run.selectors, "DefaultSelector", Mock(return_value=selector))
    with pytest.raises(OSError):
        day_run._capture_dbt(["synthetic-dbt"], tmp_path, {}, {"stdout": bytearray(), "stderr": bytearray()})
    child.wait.assert_called_once_with()


@pytest.mark.parametrize(("capture_failure", "reap_failure"), [
    (None, None), (OSError, None), (KeyboardInterrupt, None),
    (OSError, ChildProcessError), (None, ChildProcessError),
])
def test_dbt_child_evidence_and_hold_on_unconfirmed_reap(
    monkeypatch, tmp_path, capture_failure, reap_failure,
):
    """정상·수집 중단·회수 실패의 PID와 원인별 증거를 기존 실행 결과에 결속한다."""
    child = SimpleNamespace(
        pid=4123, stdout=io.BytesIO(), stderr=io.BytesIO(), returncode=None,
        kill=Mock(), terminate=Mock(),
    )

    def wait():
        if reap_failure is not None:
            raise reap_failure("synthetic reap failure")
        child.returncode = 0
        return 0

    child.wait = Mock(side_effect=wait)
    popen = Mock(return_value=child)
    selector = Mock()
    selector.__enter__ = Mock(return_value=selector)
    selector.__exit__ = Mock(return_value=False)
    selector.get_map.return_value = {}
    if capture_failure is not None:
        selector.register.side_effect = capture_failure("synthetic capture failure")
    monkeypatch.setattr(day_run.subprocess, "Popen", popen)
    monkeypatch.setattr(day_run.selectors, "DefaultSelector", Mock(return_value=selector))
    # 이 시험은 자식 회수 경로만 다루며 dbt 결과 파서는 기존 대역으로 분리한다.
    monkeypatch.setattr(day_run, "_dbt_results", lambda *args: {"passed": True})
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    settings = dict(host="stub-host.invalid", port="55432", dbname="stub-db",
                    user="stub-role", password="private-stub-password", sslmode="prefer")
    evidence = {}
    call = lambda: day_run._run_dbt("run", "t2_work", "t2_candidate", "stub-run",
                                     tmp_path, settings, evidence)
    if capture_failure is None and reap_failure is None:
        call()
        assert evidence["run"]["passed"] is True
    else:
        with pytest.raises(day_run._Hold) as caught:
            call()
        expected_error = capture_failure or reap_failure
        assert isinstance(caught.value.error, expected_error)
        assert caught.value.phase == ("dbt_capture" if capture_failure else "dbt_reap")
    result = evidence["run"]
    assert result["pid"] == 4123
    assert result["child_reaped"] is (reap_failure is None)
    assert result.get("capture_error_type") == (
        capture_failure.__name__ if capture_failure else None
    )
    assert result.get("reap_error_type") == (reap_failure.__name__ if reap_failure else None)
    if reap_failure is None:
        assert result["observed_returncode"] == 0
    else:
        assert result["returncode"] is None and "passed" not in result
    assert (tmp_path / "dbt-t2_candidate-run.log").exists()
    popen.assert_called_once()
    child.wait.assert_called_once_with()
    child.kill.assert_not_called()
    child.terminate.assert_not_called()

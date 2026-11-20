"""CLI 연결과 게시 결과의 안전한 표준 출력 경계를 합성 값으로 검증한다."""
import json
import os
import subprocess
import sys
from unittest.mock import Mock

import pytest

from lake_io import ActivationState, BronzePublishError, BronzePublishResult
from test_candidate_protection import local_lock_doubles  # noqa: F401
from test_monthly_pipeline import CODE_VERSION, LIMITS, ROWS, backend, csv_bytes, store  # noqa: F401


ENV_NAME = "INGEST_FIXTURE_CONNINFO"
FAKE_CONNINFO = "host=fixture.invalid password='synthetic-only value'"


def options(root, *, raw_name="fixture.zip", digest="f" * 64):
    return [
        "--lake-root", str(root),
        "--raw-name", raw_name,
        "--expected-sha256", digest,
        "--run-id", "cli-fixture",
        "--code-version", CODE_VERSION,
        "--conninfo-env", ENV_NAME,
        *[item for name, value in LIMITS.items()
          for item in (f"--{name.replace('_', '-')}", str(value))],
    ]


@pytest.mark.parametrize("required", ["--max-spill-bytes", "--code-version"])
def test_module_entrypoint_requires_explicit_options(tmp_path, required):
    args = options(tmp_path)
    at = args.index(required)
    del args[at:at + 2]
    fixture_env = {
        key: os.environ[key] for key in ("TMPDIR", "PYTHONPATH", "PYTHONDONTWRITEBYTECODE")
        if key in os.environ
    }
    result = subprocess.run(
        [sys.executable, "-m", "ingest", *args], capture_output=True, text=True, check=False,
        env=fixture_env | {ENV_NAME: FAKE_CONNINFO},
    )
    assert result.returncode == 2
    assert required in result.stderr
    assert FAKE_CONNINFO not in result.stdout + result.stderr
    assert "Traceback" not in result.stderr


def test_cli_forwards_explicit_options_to_monthly_api(backend, monkeypatch, capsys):
    from ingest import __main__ as cli

    monkeypatch.setenv(ENV_NAME, FAKE_CONNINFO)
    result = BronzePublishResult(Mock(run_id="cli-fixture", bronze_rows=3, quarantine_rows=2), ())
    invoke = Mock(return_value=result)
    monkeypatch.setattr(cli, "run_monthly_pipeline", invoke)

    assert cli.main(options(backend.root)) == 0

    invoked_backend, raw_name, digest, run_id = invoke.call_args.args
    assert invoked_backend.root == backend.root
    assert invoked_backend.policy.mode == "real"
    assert (raw_name, digest, run_id) == ("fixture.zip", "f" * 64, "cli-fixture")
    assert invoke.call_args.kwargs == {"conninfo": FAKE_CONNINFO, "code_version": CODE_VERSION, **LIMITS}
    out, err = capsys.readouterr()
    assert json.loads(out) == {
        "state": "confirmed", "run_id": "cli-fixture", "bronze_rows": 3, "quarantine_rows": 2,
    }
    assert err == ""


@pytest.mark.parametrize("state", [None, ActivationState.NOT_ACTIVATED, ActivationState.UNKNOWN])
def test_cli_keeps_given_state_and_redacts_error_chain(tmp_path, monkeypatch, capsys, state):
    from ingest import __main__ as cli

    monkeypatch.setenv(ENV_NAME, FAKE_CONNINFO)
    primary = ValueError(f"실패 메시지 {FAKE_CONNINFO}")
    diagnostic = OSError(f"정리 진단 {FAKE_CONNINFO}")
    error = primary if state is None else BronzePublishError("cli-fixture", state, [diagnostic])
    if state is not None:
        error.__cause__ = primary
    error.add_note(FAKE_CONNINFO)
    invoke = Mock(side_effect=error)
    monkeypatch.setattr(cli, "run_monthly_pipeline", invoke)

    assert cli.main(options(tmp_path)) != 0

    out, err = capsys.readouterr()
    assert out == ""
    assert "Traceback" not in err
    assert FAKE_CONNINFO not in err
    payload = json.loads(err)
    assert payload["run_id"] == "cli-fixture"
    assert payload["cause_type"] == "ValueError"
    if state is None:
        assert "state" not in payload
    else:
        assert payload["state"] == state.value
        assert payload["diagnostic_types"] == ["OSError"]
    invoke.assert_called_once()


def test_cli_interrupt_redacts_exception_and_does_not_retry(tmp_path, monkeypatch, capsys):
    from ingest import __main__ as cli

    monkeypatch.setenv(ENV_NAME, FAKE_CONNINFO)
    invoke = Mock(side_effect=KeyboardInterrupt(FAKE_CONNINFO))
    monkeypatch.setattr(cli, "run_monthly_pipeline", invoke)

    assert cli.main(options(tmp_path)) == 130

    out, err = capsys.readouterr()
    assert out == ""
    assert "Traceback" not in err
    assert FAKE_CONNINFO not in err
    assert json.loads(err) == {
        "error": "execution_error", "run_id": "cli-fixture", "cause_type": "KeyboardInterrupt",
    }
    invoke.assert_called_once()


def test_cli_confirmed_cleanup_diagnostics_warn_without_changing_exit(tmp_path, monkeypatch, capsys):
    from ingest import __main__ as cli

    monkeypatch.setenv(ENV_NAME, FAKE_CONNINFO)
    result = BronzePublishResult(
        Mock(run_id="cli-fixture", bronze_rows=3, quarantine_rows=2),
        (OSError(FAKE_CONNINFO),),
    )
    invoke = Mock(return_value=result)
    monkeypatch.setattr(cli, "run_monthly_pipeline", invoke)

    assert cli.main(options(tmp_path)) == 0

    out, err = capsys.readouterr()
    assert json.loads(out)["state"] == "confirmed"
    assert json.loads(err) == {
        "warning": "publication_diagnostics", "run_id": "cli-fixture", "diagnostic_types": ["OSError"],
    }
    assert FAKE_CONNINFO not in out + err
    invoke.assert_called_once()


def test_cli_missing_conninfo_env_stops_before_api(tmp_path, monkeypatch, capsys):
    from ingest import __main__ as cli

    monkeypatch.delenv(ENV_NAME, raising=False)
    invoke = Mock()
    monkeypatch.setattr(cli, "run_monthly_pipeline", invoke)

    assert cli.main(options(tmp_path)) != 0

    out, err = capsys.readouterr()
    assert out == ""
    assert json.loads(err) == {"error": "missing_conninfo_env", "run_id": "cli-fixture"}
    invoke.assert_not_called()


def test_cli_fixture_activates_through_real_pipeline(backend, tmp_path, local_lock_doubles, monkeypatch, capsys):
    from ingest import __main__ as cli
    from lake_io import reading_bronze_snapshot

    raw, digest = store(backend, tmp_path, "gzip", csv_bytes(ROWS))
    monkeypatch.setenv(ENV_NAME, FAKE_CONNINFO)

    assert cli.main(options(backend.root, raw_name=raw.name, digest=digest)) == 0

    out, err = capsys.readouterr()
    path = backend.data / "_manifests" / "_claims" / "cli-fixture.json"
    claim = json.loads(path.read_text())
    assert claim["code_version"] == CODE_VERSION
    token_exposed = claim["claim_token"] in out + err
    assert not token_exposed
    assert err == ""
    assert json.loads(out) == {
        "state": "confirmed", "run_id": "cli-fixture", "bronze_rows": 3, "quarantine_rows": 3,
    }
    with reading_bronze_snapshot(backend, "cli-reader", digest) as snapshot:
        assert snapshot.run.run_id == "cli-fixture"
        assert snapshot.run.checks.source_records == len(ROWS)


def test_cli_records_explicit_version_and_redacts_token_at_publication_boundary(
    backend, tmp_path, monkeypatch, capsys,
):
    from ingest import __main__ as cli, pipeline

    raw, digest = store(backend, tmp_path, "gzip", csv_bytes(ROWS))
    monkeypatch.setenv(ENV_NAME, FAKE_CONNINFO)
    path = backend.data / "_manifests" / "_claims" / "cli-fixture.json"
    tokens = []

    def stop_after_gate(*args, execution, split_gate_passed, **kwargs):
        assert split_gate_passed is True
        assert execution.run_id == "cli-fixture"
        claim = json.loads(path.read_text())
        assert claim["code_version"] == CODE_VERSION
        tokens.append(claim["claim_token"])
        error = ValueError(f"{tokens[0]} {FAKE_CONNINFO}")
        error.add_note(tokens[0])
        raise BronzePublishError("cli-fixture", ActivationState.NOT_ACTIVATED, [error]) from error

    publish = Mock(side_effect=stop_after_gate)
    monkeypatch.setattr(pipeline, "publish_bronze_run", publish)

    assert cli.main(options(backend.root, raw_name=raw.name, digest=digest)) == 1

    out, err = capsys.readouterr()
    assert out == ""
    assert len(tokens) == 1
    token_exposed = tokens[0] in err
    assert not token_exposed
    assert FAKE_CONNINFO not in err
    assert json.loads(err) == {
        "state": "not_activated", "run_id": "cli-fixture",
        "cause_type": "ValueError", "diagnostic_types": ["ValueError"],
    }
    publish.assert_called_once()


def test_cli_rejects_value_in_conninfo_env_option_without_echo(tmp_path, capsys):
    from ingest import __main__ as cli

    args = options(tmp_path)
    args[args.index("--conninfo-env") + 1] = FAKE_CONNINFO
    with pytest.raises(SystemExit) as stopped:
        cli.main(args)

    assert stopped.value.code == 2
    out, err = capsys.readouterr()
    assert out == ""
    assert "환경 변수의 이름" in err
    assert FAKE_CONNINFO not in err

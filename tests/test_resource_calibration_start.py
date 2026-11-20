"""실제 prefix 기동 wrapper의 경로·pin·안전 출력 경계를 검증한다."""

from hashlib import sha256
import json
import os
from pathlib import Path
import py_compile
import shutil
import subprocess
import sys

import pytest

from test_resource_calibration import RUN_ID, forbid_publication, make_zip, runner


STARTUP = Path(__file__).resolve().parents[1] / "scripts" / "resource_calibration_start.py"


@pytest.mark.parametrize(
    "scenario", [
        "success", "wrong-root", "wrong-sha", "missing-pin", "missing-both", "bad-sha",
        "optimized", "double-optimized", "secret-number",
    ],
)
def test_absolute_cli_checks_runner_pin_before_diagnostic_write(runner, make_zip, tmp_path, scenario):
    """절대 경로 CLI에서 검증한 코드만 합성 prefix를 실행하고 오류 값을 숨긴다."""
    args, _ = make_zip()
    cli = Path(runner.__file__).resolve()
    root = cli.parent.parent
    digest = sha256(cli.read_bytes()).hexdigest()
    secret = "synthetic-number-secret-never-echo"
    command = [sys.executable]
    if scenario in {"optimized", "double-optimized"}:
        command.append("-O" if scenario == "optimized" else "-OO")
    command.append(str(STARTUP))
    if scenario == "wrong-sha":
        digest = "0" * 64
    elif scenario == "bad-sha":
        digest = secret
    if scenario == "secret-number":
        args["memory_limit_bytes"] = secret
    expected_root = root
    if scenario == "wrong-root":
        # 파일과 해시는 맞지만 실제 import 출처가 이 별도 합성 루트와 다르다.
        expected_root = tmp_path / "different-candidate"
        expected_scripts = expected_root / "scripts"
        expected_scripts.mkdir(parents=True)
        (expected_scripts / cli.name).write_bytes(cli.read_bytes())
    if scenario != "missing-both":
        command.extend(("--expected-runner-root", str(expected_root)))
    if scenario not in {"missing-pin", "missing-both"}:
        command.extend(("--expected-runner-sha256", digest))
    for name, value in args.items():
        command.extend((f"--{name.replace('_', '-')}", str(value)))

    completed = subprocess.run(command, capture_output=True, text=True, timeout=20)
    if scenario == "success":
        assert completed.returncode == 0 and completed.stderr == ""
        result = json.loads(completed.stdout)
        assert result["source_records"] == 2
        assert result["raw_container_sha256_verified"] is True
        assert (args["diagnostic_root"] / "data" / "_staging" / RUN_ID).is_dir()
    else:
        assert completed.returncode == 1 and completed.stdout == ""
        assert secret not in completed.stderr
        assert str(args["diagnostic_root"]) not in completed.stderr
        error = json.loads(completed.stderr)
        assert error["phase"] == ("argument_validation" if scenario == "secret-number" else "preflight")
        assert error["reason"] == {
            "wrong-root": "runner_origin_mismatch",
            "wrong-sha": "runner_sha256_mismatch",
            "missing-pin": "runner_pin_missing",
            "missing-both": "runner_pin_missing",
            "bad-sha": "runner_pin_invalid",
            "optimized": "runner_optimized_mode",
            "double-optimized": "runner_optimized_mode",
            "secret-number": "argument_validation",
        }[scenario]
        assert not (args["diagnostic_root"] / "data").exists()
        assert sorted(path.name for path in args["diagnostic_root"].iterdir()) == ["other-diagnostic.txt"]


APPROVED_SRC = Path(__file__).resolve().parents[1] / "src"
REQUIRED_DEFINITIONS = {
    "ingest/__init__.py", "ingest/intermediate.py", "ingest/bronze_output.py",
    "ingest/pipeline.py", "ingest/split_gate.py", "ingest/run_execution.py",
    "lake_io/__init__.py", "lake_io/raw_reader.py",
}
STUB = """from ingest.intermediate import stage_records
from ingest.bronze_output import write_bronze_staging
from ingest.pipeline import _read_intermediate
from ingest.split_gate import validate_split_staging
from lake_io.raw_reader import open_raw_container
from ingest.run_execution import RunExecution

def run_prefix(**kwargs):
    raise AssertionError("합성 기동 시험에서는 교정을 실행하지 않습니다")

def main(argv=None):
    return 0

def build_error_report(error):
    return {"error_type": type(error).__name__}
"""


@pytest.fixture
def isolated_startup(tmp_path):
    """현재 checkout의 승인 Python 정의를 확인해 합성 임시 루트에 복사한다."""
    sources = {
        source.relative_to(APPROVED_SRC).as_posix(): source
        for source in APPROVED_SRC.rglob("*.py") if source.is_file()
    }
    missing = REQUIRED_DEFINITIONS - sources.keys()
    assert not missing, f"필수 Python 정의 누락: {sorted(missing)}"

    root = tmp_path / "candidate"
    scripts = root / "scripts"
    scripts.mkdir(parents=True)
    (scripts / "__init__.py").write_text("", encoding="utf-8")
    (scripts / STARTUP.name).write_bytes(STARTUP.read_bytes())
    (scripts / "resource_calibration.py").write_text(STUB, encoding="utf-8")
    for relative, source in sorted(sources.items()):
        destination = root / "src" / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, destination)
        assert destination.is_file() and destination.read_bytes() == source.read_bytes(), (
            f"Python 정의 복사 미완료: {relative}"
        )
    return root


@pytest.mark.parametrize("partial", [False, True], ids=["empty", "partial"])
def test_fixture_rejects_missing_local_python_definitions(tmp_path, monkeypatch, partial):
    """빈 목록이나 일부 정의만으로 정상 대조군을 만들지 않는다."""
    source = tmp_path / "incomplete-src"
    source.mkdir()
    if partial:
        (source / "ingest").mkdir()
        (source / "ingest" / "__init__.py").touch()
    monkeypatch.setattr(sys.modules[__name__], "APPROVED_SRC", source)
    with pytest.raises(AssertionError, match="필수 Python 정의 누락"):
        isolated_startup.__wrapped__(tmp_path)
    assert not (tmp_path / "candidate").exists()


def test_fixture_checks_that_python_definitions_were_copied(tmp_path, monkeypatch):
    """복사 함수가 반환해도 대상 정의가 없으면 fixture 생성을 중단한다."""
    def omit_copy(source, destination):
        """실제 파일을 만들지 않는 복사 결과를 재현한다."""
        return destination

    monkeypatch.setattr(shutil, "copyfile", omit_copy)
    with pytest.raises(AssertionError, match="Python 정의 복사 미완료"):
        isolated_startup.__wrapped__(tmp_path)


def pinned_arguments(root):
    """합성 러너 파일의 현재 바이트로 필수 pin을 만든다."""
    source = root / "scripts" / "resource_calibration.py"
    return ["--expected-runner-root", str(root), "--expected-runner-sha256", sha256(source.read_bytes()).hexdigest()]


def child_environment(root, ambient=None):
    """정상 출처를 명시하며 필요한 경우 음성 시험 경로를 앞에 하나 둔다."""
    paths = [root, root / "src"]
    if ambient is not None:
        paths.insert(0, ambient)
    return {**os.environ, "PYTHONPATH": os.pathsep.join(map(str, paths)), "PYTHONDONTWRITEBYTECODE": "1"}


def run_isolated(root, ambient=None):
    """기동 wrapper의 실제 파일을 새 프로세스에서 절대 경로로 호출한다."""
    return subprocess.run(
        [sys.executable, "-B", str(root / "scripts" / STARTUP.name), *pinned_arguments(root)],
        env=child_environment(root, ambient), cwd=ambient or root,
        capture_output=True, text=True, timeout=20,
    )


def assert_safe_preflight(completed, *reasons):
    """기동 오류를 좁은 분류로 확인하고 합성 원문이 출력되지 않았는지 검증한다."""
    assert completed.returncode == 1 and completed.stdout == ""
    report = json.loads(completed.stderr)
    assert report["phase"] == "preflight"
    assert report["reason"] in reasons
    assert "startup-private-marker" not in completed.stderr
    return report


def test_fresh_pinned_stub_reaches_verified_main(isolated_startup):
    """정상 대조군에서 무작업 main만 실행하고 실제 교정은 시작하지 않는다."""
    completed = run_isolated(isolated_startup)
    assert (completed.returncode, completed.stdout, completed.stderr) == (0, "", "")


def test_stale_runner_in_sys_modules_is_not_used(isolated_startup):
    """새 디스크 SHA가 같은 경로의 예전 메모리 main을 인증하지 못하게 한다."""
    shortcut = """
from hashlib import sha256
from pathlib import Path
import sys
from scripts import resource_calibration as cached
from scripts import resource_calibration_start as startup

root = Path(sys.argv[1])
source = root / "scripts" / "resource_calibration.py"
if cached.main([]) != 0:
    raise RuntimeError("합성 캐시 대조군 불일치")
source.write_text(source.read_text().replace("    return 0", "    return 1"), encoding="utf-8")
result = startup.main(["--expected-runner-root", str(root),
                       "--expected-runner-sha256", sha256(source.read_bytes()).hexdigest()])
if sys.modules.get("scripts.resource_calibration") is not cached:
    raise RuntimeError("기존 캐시를 교체했습니다")
raise SystemExit(result)
"""
    completed = subprocess.run(
        [sys.executable, "-B", "-c", shortcut, str(isolated_startup)],
        cwd=isolated_startup, env=child_environment(isolated_startup),
        capture_output=True, text=True, timeout=20,
    )
    assert_safe_preflight(completed, "runner_cached_module")


def test_pinned_runner_does_not_execute_stale_timestamp_pyc(isolated_startup, tmp_path):
    """mtime과 파일 길이가 같은 오래된 pyc의 본문을 실행하지 않는다."""
    source = isolated_startup / "scripts" / "resource_calibration.py"
    marker = tmp_path / "stale-pyc-marker"
    old = STUB + (
        "\nfrom pathlib import Path\n"
        f"if 1: Path({str(marker)!r}).write_text('startup-private-marker')\n"
    )
    source.write_text(old, encoding="utf-8")
    stamp = source.stat()
    py_compile.compile(str(source), doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP)
    source.write_text(old.replace("if 1:", "if 0:"), encoding="utf-8")
    os.utime(source, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    assert source.stat().st_size == stamp.st_size
    completed = run_isolated(isolated_startup)
    assert not marker.exists()
    assert (completed.returncode, completed.stdout, completed.stderr) == (0, "", "")


def test_runner_executes_hashed_bytes_if_file_changes_before_import(isolated_startup, tmp_path):
    """pin 검증 뒤 부모가 파일을 바꿔도 이미 검증한 runner 바이트만 실행한다."""
    scripts = isolated_startup / "scripts"
    source = scripts / "resource_calibration.py"
    changed = tmp_path / "fixture-file-was-replaced"
    executed = tmp_path / "replacement-was-executed"
    replacement = STUB + (
        "\nfrom pathlib import Path\n"
        f"Path({str(executed)!r}).write_text('startup-private-marker')\n"
    )
    (scripts / "__init__.py").write_text(
        "from pathlib import Path\n"
        f"Path({str(source)!r}).write_text({replacement!r}, encoding='utf-8')\n"
        f"Path({str(changed)!r}).touch()\n",
        encoding="utf-8",
    )
    completed = run_isolated(isolated_startup)
    assert changed.is_file()
    assert source.read_text(encoding="utf-8") == replacement
    assert not executed.exists()
    assert (completed.returncode, completed.stdout, completed.stderr) == (0, "", "")


@pytest.mark.parametrize("origin", ["runner", "scripts-parent", "ingest-parent", "lake-io-parent", "dependency"])
def test_wrong_import_origin_has_no_body_side_effect(isolated_startup, tmp_path, origin):
    """잘못된 모듈·부모 패키지·의존성 본문의 합성 쓰기를 사전에 차단한다."""
    ambient = tmp_path / "ambient"
    ambient.mkdir()
    marker = tmp_path / "diagnostic" / "unexpected.txt"
    marker_body = (
        "from pathlib import Path\n"
        f"marker = Path({str(marker)!r})\n"
        "marker.parent.mkdir(parents=True, exist_ok=True)\n"
        "marker.write_text('startup-private-marker')\n"
    )
    if origin in {"runner", "scripts-parent"}:
        package = ambient / "scripts"
        package.mkdir()
        (package / "__init__.py").write_text(marker_body if origin == "scripts-parent" else "", encoding="utf-8")
        (package / "resource_calibration.py").write_text(marker_body, encoding="utf-8")
    elif origin == "dependency":
        outside_definition = ambient / "intermediate.py"
        outside_definition.write_text(marker_body, encoding="utf-8")
        selected = isolated_startup / "src" / "ingest" / "intermediate.py"
        selected.unlink()
        selected.symlink_to(outside_definition)
    else:
        package = ambient / ("ingest" if origin == "ingest-parent" else "lake_io")
        package.mkdir()
        (package / "__init__.py").write_text(marker_body, encoding="utf-8")

    completed = run_isolated(isolated_startup, ambient)
    assert not marker.exists()
    if completed.returncode == 0:
        # pin 위치만 선택하는 구현도 허용하되 잘못된 파일이 링크된 경우는 거부해야 한다.
        assert origin != "dependency"
        assert completed.stdout == completed.stderr == ""
    else:
        assert_safe_preflight(completed, "runner_origin_mismatch", "runner_dependency_mismatch")


@pytest.mark.parametrize("target", [
    "run_prefix", "main", "build_error_report", "stage_records", "write_bronze_staging",
    "_read_intermediate", "validate_split_staging", "open_raw_container", "RunExecution",
])
def test_pin_rejects_wrong_callable_in_fresh_runner(isolated_startup, tmp_path, target):
    """해시가 맞는 모듈 안에서도 실제 호출 대상의 위치가 다르면 실행하지 않는다."""
    marker = tmp_path / "not-delegated"
    replacement = (
        "\nfrom pathlib import Path\n"
        "def replacement(*args, **kwargs):\n"
        f"    Path({str(marker)!r}).write_text('startup-private-marker')\n"
        "    raise AssertionError('startup-private-marker')\n"
        "class ReplacementClass:\n"
        "    claim = staticmethod(replacement)\n"
    )
    # 런타임에 기능을 바꾸되 캐시 거부에 가려지지 않도록 새 프로세스에서 처음 로드한다.
    (isolated_startup / "foreign_binding.py").write_text(replacement, encoding="utf-8")
    name = "ReplacementClass" if target == "RunExecution" else "replacement"
    source = isolated_startup / "scripts" / "resource_calibration.py"
    source.write_text(STUB + f"\nfrom foreign_binding import {name} as {target}\n", encoding="utf-8")
    completed = run_isolated(isolated_startup)
    reason = "runner_origin_mismatch" if target in {"run_prefix", "main", "build_error_report"} else "runner_dependency_mismatch"
    assert not marker.exists()
    assert_safe_preflight(completed, reason)


def test_pin_rejects_disguised_raw_wrapper_code(isolated_startup):
    """공식 함수의 속성을 복사해도 실제 context wrapper가 다르면 거부한다."""
    source = isolated_startup / "scripts" / "resource_calibration.py"
    source.write_text(STUB + """
from functools import wraps
from lake_io import raw_reader

@wraps(open_raw_container)
def false_wrapper(*args, **kwargs):
    raise AssertionError("startup-private-marker")

raw_reader.open_raw_container = open_raw_container = false_wrapper
""", encoding="utf-8")
    assert_safe_preflight(run_isolated(isolated_startup), "runner_dependency_mismatch")


def test_import_error_from_pinned_dependency_stays_redacted(isolated_startup):
    """출처가 맞는 합성 의존성이라도 import 오류의 원문을 출력하지 않는다."""
    source = isolated_startup / "src" / "ingest" / "intermediate.py"
    source.write_text("raise ImportError('startup-private-marker')\n", encoding="utf-8")
    assert_safe_preflight(run_isolated(isolated_startup), "runner_dependency_import_failed")

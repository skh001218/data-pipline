"""필수 출처 핀을 검증한 뒤 교정 runner의 CLI로 인자를 전달한다."""

import argparse
from contextlib import contextmanager
from hashlib import sha256
from importlib import import_module
from importlib.machinery import PathFinder, SourceFileLoader
import json
from pathlib import Path
import re
import sys
from types import FunctionType, MethodType


_SHA256_HEX = re.compile(r"[0-9a-f]{64}")
_RUNNER_MODULE = "scripts.resource_calibration"
_DEPENDENCIES = (
    ("ingest.intermediate", "stage_records"),
    ("ingest.bronze_output", "write_bronze_staging"),
    ("ingest.pipeline", "_read_intermediate"),
    ("ingest.split_gate", "validate_split_staging"),
    ("lake_io.raw_reader", "open_raw_container"),
    ("ingest.run_execution", "RunExecution"),
)


class _RunnerStartupError(ValueError):
    """진단 경로에 쓰기 전에 발견한 고정 분류의 시작 오류."""

    def __init__(self, reason, *, phase="preflight"):
        super().__init__("교정 runner 시작 검사를 통과하지 못했습니다")
        self.reason = reason
        self.phase = phase


class _ArgumentParser(argparse.ArgumentParser):
    """시작 핀 파싱 오류에 인자 원문을 노출하지 않는다."""

    def error(self, message):
        raise _RunnerStartupError("argument_validation", phase="argument_validation")


def _matches_file_origin(filename, expected):
    """실제 코드 경로가 고정 루트의 지정 파일을 가리키는지 검사한다."""
    return type(filename) is str and Path(filename).resolve() == expected


def _matches_callable_origin(value, name, module, expected, wrapper_code=None):
    """모듈 전역과 코드 위치 및 표준 contextmanager가 호출하는 함수를 확인한다."""
    if type(value) is MethodType:
        value = value.__func__
    if type(value) is not FunctionType or value.__module__ != module.__name__:
        return False
    if wrapper_code is not None:
        wrapped = getattr(value, "__wrapped__", None)
        if (value.__code__ is not wrapper_code or not value.__closure__
                or value.__closure__[0].cell_contents is not wrapped):
            return False
        value = wrapped
    return (
        type(value) is FunctionType and value.__globals__ is vars(module)
        and value.__code__.co_name == name
        and _matches_file_origin(value.__code__.co_filename, expected)
    )


class _CheckedSourceLoader(SourceFileLoader):
    """선택된 소스만 컴파일한다. 바이트코드 캐시를 읽거나 쓰지 않는다."""

    def __init__(self, name, path, verified_bytes=None):
        super().__init__(name, path)
        self.verified_bytes = verified_bytes

    def get_code(self, fullname):
        """runner는 해시를 계산한 동일 바이트를 다시 열지 않고 컴파일한다."""
        source = self.verified_bytes
        if source is None:
            source = self.get_data(self.path)
        return self.source_to_code(source, self.path)


class _CheckedImports:
    """기동 문맥의 검사 대상 모듈에만 사전 검증한 import 명세를 제공한다."""

    def __init__(self, specs):
        self.specs = specs

    def find_spec(self, fullname, path=None, target=None):
        """범위 밖 import는 기존 Python finder에 맡긴다."""
        return self.specs.get(fullname)


def _package_spec(name, directory, reason):
    """부모를 import하지 않고 일반 패키지 또는 scripts 네임스페이스 위치를 검사한다."""
    spec = PathFinder.find_spec(name)
    if spec is None or spec.submodule_search_locations is None:
        raise _RunnerStartupError(reason)
    locations = list(spec.submodule_search_locations)
    if len(locations) != 1 or not _matches_file_origin(locations[0], directory):
        raise _RunnerStartupError(reason)
    cached = sys.modules.get(name)
    if name in sys.modules:
        # startup 모듈을 import한 경우의 올바른 scripts 부모만 재사용할 수 있다.
        namespace = getattr(cached, "__dict__", {})
        paths = list(namespace.get("__path__", ()))
        if (name != "scripts" or len(paths) != 1 or not _matches_file_origin(paths[0], directory)
                or (spec.origin is None and namespace.get("__file__") is not None)
                or (spec.origin is not None
                    and not _matches_file_origin(namespace.get("__file__"), directory / "__init__.py"))):
            raise _RunnerStartupError(reason)
    if spec.origin is None and name == "scripts":
        spec.submodule_search_locations = [str(directory)]
        return spec
    source = directory / "__init__.py"
    if not _matches_file_origin(spec.origin, source):
        raise _RunnerStartupError(reason)
    spec.loader = _CheckedSourceLoader(name, str(source))
    return spec


def _module_spec(name, source, directory, reason, verified_bytes=None):
    """부모 초기화 없이 자식의 파일 출처를 찾고 소스 전용 loader로 제한한다."""
    spec = PathFinder.find_spec(name, [str(directory)])
    if (spec is None or spec.submodule_search_locations is not None
            or not _matches_file_origin(spec.origin, source)):
        raise _RunnerStartupError(reason)
    spec.loader = _CheckedSourceLoader(name, str(source), verified_bytes)
    return spec


def _startup_imports(root, expected, verified_bytes):
    """runner·부모·지정 생산 모듈의 명세를 본문 실행 전에 모두 검사한다."""
    if _RUNNER_MODULE in sys.modules:
        raise _RunnerStartupError("runner_cached_module")
    runner_reason = "runner_origin_mismatch"
    dependency_reason = "runner_dependency_mismatch"
    directories = {name: root / "src" / name for name in ("ingest", "lake_io")}
    specs = {"scripts": _package_spec("scripts", expected.parent, runner_reason)}
    specs[_RUNNER_MODULE] = _module_spec(
        _RUNNER_MODULE, expected, expected.parent, runner_reason, verified_bytes,
    )
    for name, directory in directories.items():
        specs[name] = _package_spec(name, directory, dependency_reason)
    for name, _ in _DEPENDENCIES:
        if name in sys.modules:
            raise _RunnerStartupError(dependency_reason)
        package, module = name.split(".")
        directory = directories[package]
        specs[name] = _module_spec(name, directory / f"{module}.py", directory, dependency_reason)
    return _CheckedImports(specs)


def _verify_dependency_origins(root, runner):
    """검증할 runner가 이미 가져온 생산 API의 실제 모듈과 코드를 대조한다."""
    wrapper_code = contextmanager(_matches_callable_origin).__code__
    for module_name, name in _DEPENDENCIES:
        dependency = getattr(runner, name, None)
        expected = (root / "src").joinpath(*module_name.split(".")).with_suffix(".py")
        module = sys.modules.get(module_name)
        if (module is None or not _matches_file_origin(getattr(module, "__file__", None), expected)
                or not _matches_file_origin(getattr(getattr(module, "__spec__", None), "origin", None), expected)
                or getattr(module, name, None) is not dependency):
            raise _RunnerStartupError("runner_dependency_mismatch")
        if name == "RunExecution":
            if (type(dependency) is not type or dependency.__module__ != module_name
                    or not all(_matches_callable_origin(
                        getattr(dependency, method, None), method, module, expected,
                        wrapper_code if method == "running" else None,
                    ) for method in ("__new__", "claim", "running", "stage"))):
                raise _RunnerStartupError("runner_dependency_mismatch")
        elif not _matches_callable_origin(
            dependency, name, module, expected, wrapper_code if name == "open_raw_container" else None,
        ):
            raise _RunnerStartupError("runner_dependency_mismatch")


def _verified_runner(expected_root, expected_sha256):
    """핀과 실제 사용 바인딩을 검사하고 승인된 CLI 및 보고서 함수만 반환한다."""
    if expected_root is None or expected_sha256 is None:
        raise _RunnerStartupError("runner_pin_missing")
    root = Path(expected_root)
    if not root.is_absolute() or _SHA256_HEX.fullmatch(expected_sha256) is None:
        raise _RunnerStartupError("runner_pin_invalid")
    root = root.resolve()
    expected = root / "scripts" / "resource_calibration.py"
    # 해시가 다른 예상 파일은 import에 앞서 거부한다.
    if expected.resolve() != expected or not expected.is_file():
        raise _RunnerStartupError("runner_origin_mismatch")
    verified_bytes = expected.read_bytes()
    if sha256(verified_bytes).hexdigest() != expected_sha256:
        raise _RunnerStartupError("runner_sha256_mismatch")
    finder = _startup_imports(root, expected, verified_bytes)
    # sys.path와 기존 모듈 캐시는 고치지 않는다. 선택한 명세는 import 동안만 적용한다.
    sys.meta_path.insert(0, finder)
    try:
        runner = import_module(_RUNNER_MODULE)
    except BaseException as error:
        raise _RunnerStartupError("runner_dependency_import_failed") from error
    finally:
        sys.meta_path.remove(finder)
    if (not _matches_file_origin(getattr(runner, "__file__", None), expected)
            or not _matches_file_origin(getattr(getattr(runner, "__spec__", None), "origin", None), expected)):
        raise _RunnerStartupError("runner_origin_mismatch")
    for name in ("run_prefix", "main", "build_error_report"):
        if not _matches_callable_origin(getattr(runner, name, None), name, runner, expected):
            raise _RunnerStartupError("runner_origin_mismatch")
    _verify_dependency_origins(root, runner)
    return runner.main, runner.build_error_report


def _emit_failure(phase, reason):
    """아직 검증되지 않은 runner의 코드나 예외 내용을 오류 출력에 사용하지 않는다."""
    print(json.dumps({
        "error_type": "_RunnerStartupError", "phase": phase, "reason": reason,
    }), file=sys.stderr)
    return 1


def main(argv=None) -> int:
    """시작 핀만 소비하고 나머지 인자는 검증된 runner CLI에 그대로 전달한다."""
    try:
        if sys.flags.optimize != 0:
            raise _RunnerStartupError("runner_optimized_mode")
        parser = _ArgumentParser(add_help=False, allow_abbrev=False)
        parser.add_argument("--expected-runner-root")
        parser.add_argument("--expected-runner-sha256")
        options, remaining = parser.parse_known_args(argv)
        runner_main, build_error_report = _verified_runner(
            options.expected_runner_root, options.expected_runner_sha256,
        )
    except _RunnerStartupError as error:
        return _emit_failure(error.phase, error.reason)
    except (Exception, KeyboardInterrupt):
        return _emit_failure("preflight", "runner_pin_check_failed")

    try:
        return runner_main(remaining)
    except (Exception, KeyboardInterrupt) as error:
        # runner CLI 밖으로 전파된 오류도 검증된 안전 보고서로만 직렬화한다.
        try:
            encoded = json.dumps(build_error_report(error))
        except (Exception, KeyboardInterrupt):
            return _emit_failure("unknown", "execution_failed")
        print(encoded, file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

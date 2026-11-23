"""4단계 결함 주입 배치와 입력 manifest의 식별자를 계산한다."""

from collections.abc import Iterable
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess

_MODULE_PATH = "src/ingest/fault_identity.py"


def _validate_json_value(value: object) -> None:
    # JSON 인코더가 허용하는 실수, null, 튜플, 숫자 키는 계약에서 제외한다.
    if isinstance(value, (str, int, bool)):
        return
    if isinstance(value, list):
        for item in value:
            _validate_json_value(item)
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("fault_config object keys must be strings")
            _validate_json_value(item)
        return
    raise ValueError("fault_config values must be strings, integers, booleans, lists or objects")


def _canonical_sha256(value: object) -> str:
    canonical = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return sha256(canonical.encode("utf-8")).hexdigest()


def input_fingerprint(rows: Iterable[list[str]]) -> str:
    """manifest의 문자열 5열 행을 정렬해 입력 fingerprint를 계산한다."""
    manifest_rows = list(rows)
    for row in manifest_rows:
        if not isinstance(row, list) or len(row) != 5 or not all(
            isinstance(column, str) for column in row
        ):
            raise ValueError("each manifest row must be a list of five strings")
    return _canonical_sha256(sorted(manifest_rows))


def _read_git(repository: Path, *args: str) -> bytes:
    # 호출 환경의 Git 경로 재지정을 차단하고 상태 조회에서 인덱스를 쓰지 않는다.
    env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
    }
    try:
        result = subprocess.run(
            ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", *args],
            cwd=repository,
            env=env,
            capture_output=True,
            check=True,
        )
    except (OSError, subprocess.CalledProcessError) as error:
        raise ValueError(f"cannot verify repository with git {args[0]}") from error
    return result.stdout


def _code_version(repository: Path) -> str:
    root = repository.resolve()
    if Path(__file__).resolve() != root / _MODULE_PATH:
        raise ValueError("repository must contain the running fault_identity module")

    top_level = _read_git(root, "rev-parse", "--show-toplevel").removesuffix(b"\n")
    if not top_level or Path(os.fsdecode(top_level)).resolve() != root:
        raise ValueError("repository must be the Git worktree root")

    # 추적 파일 중 Git이 작업 트리 변경 확인을 생략하도록 표시된 파일도 거부한다.
    tracked = _read_git(root, "ls-files", "-v", "--error-unmatch", "--", _MODULE_PATH)
    if tracked != f"H {_MODULE_PATH}\n".encode("ascii"):
        raise ValueError("running fault_identity module must be tracked and checked by Git")

    head = _read_git(root, "rev-parse", "--verify", "HEAD^{commit}").removesuffix(b"\n")
    if not re.fullmatch(rb"[0-9a-f]{40}", head):
        raise ValueError("Git HEAD must be a 40-character lowercase SHA-1")
    status = _read_git(
        root, "status", "--porcelain=v1", "--untracked-files=all", "--ignore-submodules=none"
    )
    if status:
        raise ValueError("Git worktree must be clean")
    return head.decode("ascii")


def fault_batch_id(
    *, repository: Path, fault_config: dict, seed: int, input_fingerprint: str
) -> str:
    """검증한 Git HEAD와 명시된 입력값으로 결함 배치 식별자를 계산한다."""
    if not isinstance(fault_config, dict):
        raise ValueError("fault_config must be an object")
    _validate_json_value(fault_config)
    if not isinstance(seed, int) or isinstance(seed, bool):
        raise ValueError("seed must be an integer")
    if not isinstance(input_fingerprint, str) or not re.fullmatch(
        r"[0-9a-f]{64}", input_fingerprint
    ):
        raise ValueError("input_fingerprint must be a 64-character lowercase SHA-256")

    return _canonical_sha256(
        {
            "schema": 1,
            "code_version": _code_version(repository),
            "fault_config": fault_config,
            "seed": seed,
            "input_fingerprint": input_fingerprint,
        }
    )

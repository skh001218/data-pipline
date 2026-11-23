"""4단계 결함 주입 식별자의 해시 및 입력 계약을 검증한다."""

import subprocess
from hashlib import sha256
from pathlib import Path

import pytest


REPOSITORY = Path(__file__).resolve().parents[1]
MODULE_PATH = "src/ingest/fault_identity.py"
HEAD = "a1" * 20
INPUT_DIGEST = "b2" * 32


def test_input_fingerprint_sorts_rows_and_hashes_canonical_utf8():
    from ingest.fault_identity import input_fingerprint

    early = ["이벤트", "날짜=2019-10-01", "v1", "가.parquet", "a" * 64]
    late = ["이벤트", "날짜=2019-10-02", "v1", "나.parquet", "b" * 64]

    # 기대값은 명세대로 쓴 JSON의 UTF-8 바이트에서 독립적으로 계산한다.
    canonical = (
        '[["이벤트","날짜=2019-10-01","v1","가.parquet","' + "a" * 64
        + '"],["이벤트","날짜=2019-10-02","v1","나.parquet","' + "b" * 64 + '"]]'
    )
    expected = sha256(canonical.encode("utf-8")).hexdigest()

    assert input_fingerprint([late, early]) == expected
    assert input_fingerprint([early, late]) == expected


@pytest.fixture
def git_metadata(monkeypatch):
    # 실제 Git 실행 없이 명시한 저장소의 읽기 전용 Git 응답을 돌려준다.
    def install(*, repository=REPOSITORY, head=None, dirty=False, tracked=True):
        def run(command, **options):
            assert command[0] == "git"
            args = list(command[1:])
            if "-C" in args:
                index = args.index("-C")
                assert Path(args[index + 1]).resolve() == repository
                del args[index:index + 2]
            else:
                assert Path(options["cwd"]).resolve() == repository

            returncode = 0
            stdout = ""
            if "rev-parse" in args and "--show-toplevel" in args:
                stdout = f"{repository}\n"
            elif "rev-parse" in args and "HEAD^{commit}" in args:
                stdout = f"{HEAD if head is None else head}\n"
            elif "status" in args:
                stdout = f" M {MODULE_PATH}\n" if dirty else ""
            elif "ls-files" in args:
                assert MODULE_PATH in args
                if tracked:
                    stdout = f"H {MODULE_PATH}\n"
                elif "--error-unmatch" in args:
                    returncode = 1
            else:
                pytest.fail(f"예상하지 않은 Git 호출 {command!r}")

            stderr = ""
            if not (options.get("text") or options.get("encoding") or options.get("universal_newlines")):
                stdout = stdout.encode("utf-8")
                stderr = stderr.encode("utf-8")
            result = subprocess.CompletedProcess(command, returncode, stdout, stderr)
            if options.get("check"):
                result.check_returncode()
            return result

        monkeypatch.setattr(subprocess, "run", run)

    return install


def test_fault_batch_id_hashes_canonical_payload(git_metadata):
    from ingest.fault_identity import fault_batch_id

    git_metadata()
    config = {"이름": "고정", "enabled": [True, {"나": False, "가": 2}]}

    # 키 순서, JSON 구분자, 불리언 표기, UTF-8을 기대 바이트에 직접 고정한다.
    canonical = (
        '{"code_version":"' + HEAD
        + '","fault_config":{"enabled":[true,{"가":2,"나":false}],"이름":"고정"}'
        + ',"input_fingerprint":"' + INPUT_DIGEST + '","schema":1,"seed":-7}'
    )
    expected = sha256(canonical.encode("utf-8")).hexdigest()

    assert fault_batch_id(
        repository=REPOSITORY, fault_config=config, seed=-7, input_fingerprint=INPUT_DIGEST
    ) == expected


@pytest.mark.parametrize("value", [1.25, None, {1: "숫자 키"}], ids=["float", "null", "non-string-key"])
def test_fault_batch_id_rejects_invalid_nested_config(git_metadata, value):
    from ingest.fault_identity import fault_batch_id

    git_metadata()
    with pytest.raises((TypeError, ValueError)):
        fault_batch_id(
            repository=REPOSITORY,
            fault_config={"값": [value]},
            seed=7,
            input_fingerprint=INPUT_DIGEST,
        )


@pytest.mark.parametrize(
    "seed,digest",
    [
        (True, INPUT_DIGEST),
        (7, INPUT_DIGEST.upper()),
        (7, INPUT_DIGEST[:-1]),
        (7, INPUT_DIGEST + "\n"),
    ],
    ids=["bool-seed", "uppercase-digest", "short-digest", "newline-digest"],
)
def test_fault_batch_id_rejects_invalid_seed_or_digest(git_metadata, seed, digest):
    from ingest.fault_identity import fault_batch_id

    git_metadata()
    with pytest.raises((TypeError, ValueError)):
        fault_batch_id(repository=REPOSITORY, fault_config={}, seed=seed, input_fingerprint=digest)


@pytest.mark.parametrize(
    "metadata",
    [
        {"dirty": True},
        {"tracked": False},
        {"head": HEAD.upper()},
        {"head": HEAD[:-1]},
        {"head": f" {HEAD}"},
    ],
    ids=["dirty", "untracked", "uppercase-head", "short-head", "space-prefixed-head"],
)
def test_fault_batch_id_rejects_invalid_git_metadata(git_metadata, metadata):
    from ingest.fault_identity import fault_batch_id

    git_metadata(**metadata)
    with pytest.raises((ValueError, RuntimeError)):
        fault_batch_id(
            repository=REPOSITORY, fault_config={}, seed=7, input_fingerprint=INPUT_DIGEST
        )


def test_fault_batch_id_rejects_different_clean_repository(git_metadata, tmp_path):
    from ingest.fault_identity import fault_batch_id

    # 다른 루트에 동일 상대 경로를 만들어도 실행 모듈의 실제 경로와 일치해야 한다.
    other_repository = tmp_path.resolve()
    other_module = other_repository / MODULE_PATH
    other_module.parent.mkdir(parents=True)
    other_module.touch()
    git_metadata(repository=other_repository)
    with pytest.raises((ValueError, RuntimeError)):
        fault_batch_id(
            repository=other_repository, fault_config={}, seed=7, input_fingerprint=INPUT_DIGEST
        )

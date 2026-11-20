"""일반 합성 파일에 대해 ledger의 fd I/O 경계를 검산한다."""

from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import sys

import pytest

from scripts import resource_calibration_ledger as ledger


@pytest.fixture
def basis_attestation():
    """A5-2의 고정 필드로 합성 기준 증명 문서를 만든다."""
    return {
        "schema": "elp-calibration-project-basis/v1",
        "decision_id": "합성-결정",
        "path_decision_path": "/synthetic/decision.json",
        "path_decision_sha256": "a" * 64,
        "locator_path": "/synthetic/locator.json",
        "expected_trust_copy_sha256": "b" * 64,
    }


def test_basis_attestation_parses_external_json_and_encodes_a_round_trip(basis_attestation):
    """외부 JSON을 해석하고 같은 필드로 UTF-8 문서를 직렬화한다."""
    raw = json.dumps(basis_attestation, ensure_ascii=False, indent=2).encode("utf-8")
    assert ledger.parse_document("basis_attestation", raw) == basis_attestation
    encoded = ledger.encode_document("basis_attestation", basis_attestation)
    assert encoded.endswith(b"\n")
    assert json.loads(encoded) == basis_attestation


@pytest.mark.parametrize(("field", "value", "error"), [
    ("schema", "elp-calibration-project-basis/v2", "unsupported_ledger_document_schema"),
    ("decision_id", False, "invalid_ledger_string"),
    ("path_decision_path", "decision.json", "invalid_ledger_absolute_path"),
    ("locator_path", "/synthetic//locator.json", "invalid_ledger_leaf_name"),
    ("path_decision_sha256", "A" * 64, "invalid_ledger_sha256"),
    ("expected_trust_copy_sha256", "a" * 63, "invalid_ledger_sha256"),
    ("receipt", {}, "invalid_ledger_document_keys"),
])
def test_basis_attestation_parser_and_encoder_enforce_schema(basis_attestation, field, value, error):
    """허용되지 않는 schema, 필드 값, 추가 키를 양쪽 API에서 거부한다."""
    invalid = {**basis_attestation, field: value}
    with pytest.raises(ValueError, match=error):
        ledger.parse_document("basis_attestation", json.dumps(invalid).encode("utf-8"))
    with pytest.raises(ValueError, match=error):
        ledger.encode_document("basis_attestation", invalid)


@pytest.mark.parametrize("field", [
    "schema", "decision_id", "path_decision_path", "path_decision_sha256",
    "locator_path", "expected_trust_copy_sha256",
])
def test_basis_attestation_parser_and_encoder_require_every_key(basis_attestation, field):
    """필수 키 하나라도 빠지면 파서와 인코더가 거부한다."""
    del basis_attestation[field]
    with pytest.raises(ValueError, match="invalid_ledger_document_keys"):
        ledger.parse_document("basis_attestation", json.dumps(basis_attestation).encode("utf-8"))
    with pytest.raises(ValueError, match="invalid_ledger_document_keys"):
        ledger.encode_document("basis_attestation", basis_attestation)


@pytest.mark.parametrize(("transform", "error"), [
    ("bom", "invalid_ledger_document_bytes"),
    ("duplicate", "duplicate_ledger_document_key"),
    ("nan", "nonfinite_ledger_document_number"),
    ("infinity", "nonfinite_ledger_document_number"),
    ("array", "invalid_ledger_document_keys"),
    ("invalid_utf8", "invalid_ledger_document_json"),
])
def test_basis_attestation_rejects_invalid_raw_json(basis_attestation, transform, error):
    """원본 바이트의 엄격한 JSON 검사를 기준 증명에도 적용한다."""
    raw = json.dumps(basis_attestation).encode("utf-8")
    invalid = {
        "bom": b"\xef\xbb\xbf" + raw,
        "duplicate": b'{"decision_id":"duplicate",' + raw[1:],
        "nan": raw[:-1] + b',"number":NaN}',
        "infinity": raw[:-1] + b',"number":Infinity}',
        "array": b"[" + raw + b"]",
        "invalid_utf8": raw.replace(b"synthetic", b"\xff"),
    }[transform]
    with pytest.raises(ValueError, match=error):
        ledger.parse_document("basis_attestation", invalid)


@pytest.mark.parametrize("invalid", ["symlink", "write_mode", "noncanonical", "missing"])
def test_parent_validation_rejects_both_parent_pair_before_mutation(tmp_path, invalid):
    """두 번째 부모가 잘못되면 호출자에게 첫 번째 부모도 넘기지 않는다."""
    root_parent = tmp_path / "root-parent"
    root_parent.mkdir(mode=0o700)
    other = tmp_path / "other"
    other.mkdir(mode=0o700)
    config = str(other / "synthetic-config")
    if invalid == "symlink":
        alias = tmp_path / "alias"
        alias.symlink_to(other, target_is_directory=True)
        config = str(alias / "synthetic-config")
    elif invalid == "write_mode":
        other.chmod(0o770)
    elif invalid == "noncanonical":
        config = f"{other}//synthetic-config"
    else:
        config = str(other / "missing" / "synthetic-config")
    with pytest.raises((OSError, ValueError)):
        with ledger.open_parent_pair(str(root_parent / "synthetic-root"), config):
            pytest.fail("검사하지 않은 부모가 노출됐습니다")
    assert not list(root_parent.iterdir()) and not list(other.iterdir())


def test_held_parent_pair_pins_both_directories_across_name_replacement(tmp_path):
    """두 부모 이름이 바뀌어도 열린 fd로 처음에 연 위치에만 기록한다."""
    first, second, substitute = (tmp_path / name for name in ("first", "second", "substitute"))
    for directory in (first, second, substitute):
        directory.mkdir(mode=0o700)
    with ledger.open_parent_pair(str(first / "sample-a"), str(second / "sample-b")) as parents:
        first.rename(tmp_path / "first-held")
        second.rename(tmp_path / "second-held")
        first.symlink_to(substitute, target_is_directory=True)
        second.symlink_to(substitute, target_is_directory=True)
        for kind, value in (("root", b"alpha"), ("config", b"beta")):
            fd, name = parents[f"{kind}_parent_fd"], parents[f"{kind}_name"]
            result = ledger.install_verified_bytes(fd, name, value)
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            assert result == {"sha256": sha256(value).hexdigest(), "dev": info.st_dev,
                              "ino": info.st_ino, "size": len(value)}
            assert stat.S_IMODE(info.st_mode) == 0o600
    assert not list(substitute.iterdir())
    assert (tmp_path / "first-held" / "sample-a").read_bytes() == b"alpha"
    assert (tmp_path / "second-held" / "sample-b").read_bytes() == b"beta"
    for key in ("root_parent_fd", "config_parent_fd"):
        with pytest.raises(OSError):
            os.fstat(parents[key])


def test_install_verifies_complete_bytes_on_same_fd_with_short_io(tmp_path, monkeypatch):
    """부분 쓰기와 부분 읽기를 하나의 O_RDWR fd에서 완료한다."""
    payload = b"synthetic-bytes"
    real_write, real_read, real_seek = os.write, os.read, os.lseek
    events = []

    def write(fd, data):
        """한 번에 일부 바이트만 쓴다."""
        events.append(("write", fd))
        return real_write(fd, data[:3])

    def read(fd, size):
        """한 번에 일부 바이트만 읽는다."""
        events.append(("read", fd))
        return real_read(fd, min(size, 2))

    def seek(fd, offset, whence):
        """동일 fd를 처음으로 되감는지 기록한다."""
        events.append(("seek", fd))
        return real_seek(fd, offset, whence)

    with ledger.open_parent_pair(str(tmp_path / "unused"), str(tmp_path / "sample")) as parents:
        with monkeypatch.context() as patch:
            patch.setattr(ledger.os, "write", write)
            patch.setattr(ledger.os, "read", read)
            patch.setattr(ledger.os, "lseek", seek)
            result = ledger.install_verified_bytes(parents["config_parent_fd"], "sample", payload)
    kinds = [kind for kind, _ in events]
    assert len({fd for _, fd in events}) == 1
    assert kinds.count("write") > 1 and kinds.count("read") > 1 and kinds.count("seek") == 1
    assert kinds == sorted(kinds, key=("write", "seek", "read").index)
    assert result["sha256"] == sha256(payload).hexdigest()
    assert {path.name: path.read_bytes() for path in tmp_path.iterdir()} == {"sample": payload}


@pytest.mark.parametrize("failure", ["zero_write", "short_read", "link_collision", "parent_sync"])
def test_install_failure_preserves_remaining_names_and_install_state(tmp_path, monkeypatch, failure):
    """설치 전후 실패의 상태와 기존 파일 및 남은 이름을 보존한다."""
    target = tmp_path / "sample"
    if failure == "link_collision":
        target.write_bytes(b"existing")
    real_fsync = os.fsync
    sync_error = OSError("synthetic-private-sync")
    with ledger.open_parent_pair(str(tmp_path / "unused"), str(target)) as parents:
        parent = parents["config_parent_fd"]

        def fsync(fd):
            """부모 동기화에서만 설치 후 실패를 만든다."""
            if fd == parent:
                raise sync_error
            real_fsync(fd)

        with monkeypatch.context() as patch:
            if failure == "zero_write":
                patch.setattr(ledger.os, "write", lambda *_: 0)
            elif failure == "short_read":
                patch.setattr(ledger.os, "read", lambda *_: b"")
            elif failure == "parent_sync":
                patch.setattr(ledger.os, "fsync", fsync)
            with pytest.raises(OSError) as caught:
                ledger.install_verified_bytes(parent, target.name, b"synthetic-payload")
    state = caught.value.ledger_io_state
    assert state["target_name"] == target.name and state["cleanup_error_types"] == []
    assert state["install_attempted"] is (failure in {"link_collision", "parent_sync"})
    assert "synthetic-private" not in repr(state) and "synthetic-payload" not in repr(state)
    temp = tmp_path / state["temp_name"]
    if failure == "parent_sync":
        assert caught.value is sync_error and target.read_bytes() == b"synthetic-payload"
        assert not temp.exists()
    elif failure == "link_collision":
        assert target.read_bytes() == b"existing" and temp.is_file()
    else:
        assert not target.exists() and temp.is_file()


def test_file_fsync_primary_beats_actual_close_then_error(tmp_path, monkeypatch):
    """파일을 실제로 닫고 오류가 나도 fsync 예외와 잔존 증거를 보존한다."""
    primary = OSError("synthetic-private-fsync")
    real_close = os.close
    closed = []

    def fsync(fd):
        """파일 동기화의 최초 오류를 발생시킨다."""
        raise primary

    def close(fd):
        """실제 close 뒤 추가 예외를 발생시키고 중복 호출을 검출한다."""
        closed.append(fd)
        real_close(fd)
        raise PermissionError("synthetic-private-close")

    with ledger.open_parent_pair(str(tmp_path / "unused"), str(tmp_path / "sample")) as parents:
        with monkeypatch.context() as patch:
            patch.setattr(ledger.os, "fsync", fsync)
            patch.setattr(ledger.os, "close", close)
            with pytest.raises(OSError) as caught:
                ledger.install_verified_bytes(parents["config_parent_fd"], "sample", b"synthetic-payload")
    assert caught.value is primary and len(closed) == 1
    state = primary.ledger_io_state
    assert state["cleanup_error_types"] == ["PermissionError"]
    assert state["install_attempted"] is False and not (tmp_path / "sample").exists()
    assert (tmp_path / state["temp_name"]).is_file()


def _require_ledger_behavior(name):
    """신규 공개 동작을 시험 본문에서만 호출해 수집 오류와 구분한다."""
    implementation = getattr(ledger, name, None)
    if implementation is None:
        pytest.fail(f"{name} 동작 미구현", pytrace=False)
    return implementation


def _synthetic_policy(base):
    """격리된 합성 namespace의 보호 집합을 준비한다."""
    return {
        key: [str(base / name)]
        for key, name in (
            ("protected_checkout_roots", "other-checkout"),
            ("protected_lake_roots", "lake"),
            ("hermes_cache_roots", "cache"),
            ("temp_roots", "temp"),
        )
    }


def _document_examples(base):
    """v4의 네 문서와 SHA가 아닌 tool revision 예시를 반환한다."""
    config = str(base / "config")
    root = str(base / "root")
    return {
        "record": {
            "schema": "elp-calibration-ledger-bootstrap/v1",
            "root": root, "config_path": config, "created_at_utc": "2026-11-20T01:02:03Z",
            "uid": os.getuid(), "path_decision_id": "합성-경로",
            "tool": {"path": "scripts/example.py", "sha256": "a" * 64, "git_commit": "e8cb72b9"},
        },
        "config": {
            "schema": "elp-calibration-ledger-config/v1", "root": root,
            "bootstrap_record_sha256": "a" * 64, "path_decision_id": "합성-경로",
        },
        "activation": {
            "schema": "elp-calibration-ledger-activation/v1", "decision_id": "합성-발급",
            "path_decision_id": "합성-경로", "config_path": config, "config_sha256": "b" * 64,
            "record_sha256": "a" * 64, "root_path": root, "root_dev": 1, "root_ino": 2,
            "verified_at_utc": "2026-11-20T01:02:03.123456789Z",
        },
        "locator": {
            "schema": "elp-calibration-ledger-locator/v1",
            "activation_path": str(base / "activation"), "activation_sha256": "c" * 64,
        },
    }


def test_policy_protects_equal_and_descendant_paths_independently(tmp_path, monkeypatch):
    validate = _require_ledger_behavior("validate_protected_paths")
    protected = _synthetic_policy(tmp_path)
    code_root = str(tmp_path / "synthetic-code-root")
    for name in ("HOME", "TMPDIR", "TMP", "TEMP"):
        monkeypatch.setenv(name, str(tmp_path / "different-ambient-value"))
    monkeypatch.chdir(tmp_path)
    # 경로 정책은 현재 실행 환경을 다시 조회하지 않는다.
    monkeypatch.setattr(sys, "argv", ["synthetic", "--root", str(tmp_path / "elsewhere")])
    roots = [value[0] for value in protected.values()] + [code_root]
    for root in roots:
        for path in (root, root + "/nested/path"):
            with pytest.raises(ValueError, match="protected"):
                validate([path], protected_sets=protected, code_root=code_root)
        validate([root + "-sibling/file"], protected_sets=protected, code_root=code_root)
    checkout = Path(__file__).resolve().parents[1]
    target = str(checkout / "synthetic-protected-probe")
    with pytest.raises(ValueError, match="protected"):
        validate([target], protected_sets=protected, code_root=str(checkout))
    sibling = checkout.with_name(checkout.name + "-sibling")
    validate([str(sibling / "synthetic-unprotected-probe")], protected_sets=protected, code_root=str(checkout))


@pytest.mark.parametrize("invalid", ["missing", "extra", "empty", "string", "integer",
                                    "relative", "double_slash", "dot", "trailing_slash"])
def test_policy_rejects_each_malformed_protection_group(tmp_path, invalid):
    validate = _require_ledger_behavior("validate_protected_paths")
    protected = _synthetic_policy(tmp_path)
    for group in protected:
        supplied = protected.copy()
        if invalid == "missing":
            supplied.pop(group)
        elif invalid == "extra":
            supplied["unknown"] = [str(tmp_path)]
        else:
            supplied[group] = {
                "empty": [], "string": str(tmp_path), "integer": [1], "relative": ["relative"],
                "double_slash": [f"{tmp_path}//alias"], "dot": [f"{tmp_path}/../other"],
                "trailing_slash": [f"{tmp_path}/"],
            }[invalid]
        with pytest.raises(ValueError):
            validate([str(tmp_path / "target")], protected_sets=supplied,
                     code_root=str(tmp_path / "synthetic-code-root"))


@pytest.mark.parametrize("kind", ["record", "config", "activation", "locator"])
def test_documents_canonical_round_trip(tmp_path, kind):
    encode = _require_ledger_behavior("encode_document")
    parse = _require_ledger_behavior("parse_document")
    payload = _document_examples(tmp_path)[kind]
    expected = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    assert encode(kind, payload) == (expected + "\n").encode("utf-8")
    assert parse(kind, encode(kind, payload)) == payload


@pytest.mark.parametrize("kind", ["record", "config", "activation", "locator"])
def test_documents_reject_non_exact_shape_and_strict_byte_violations(tmp_path, kind):
    parse = _require_ledger_behavior("parse_document")
    encode = _require_ledger_behavior("encode_document")
    payload = _document_examples(tmp_path)[kind]
    raw = json.dumps(payload).encode()
    invalid_payloads = [
        dict(payload, extra=1), dict(payload, schema=payload["schema"].replace("v1", "v2")),
        {k: v for k, v in payload.items() if k != "schema"},
    ]
    for changed in invalid_payloads:
        with pytest.raises(ValueError):
            parse(kind, json.dumps(changed).encode())
        with pytest.raises(ValueError):
            encode(kind, changed)
    forms = [b"\xef\xbb\xbf" + raw, b"\xff" + raw, raw.decode().encode("utf-16"), b"[]",
             b'{"schema":null,' + raw[1:], b'{"bad":NaN}', b'{"bad":Infinity}',
             b'{"bad":-Infinity}', raw + b"{}", bytearray(raw)]
    for invalid in forms:
        with pytest.raises(ValueError):
            parse(kind, invalid)
    with pytest.raises(ValueError):
        parse("unsupported", raw)


@pytest.mark.parametrize(("kind", "field", "value"), [
    ("record", "uid", True), ("activation", "root_dev", False), ("activation", "root_ino", 2.0),
    ("record", "created_at_utc", "2026-02-30T01:02:03Z"),
    ("record", "created_at_utc", "2026-11-20T01:02:03+00:00"),
    ("activation", "verified_at_utc", "2026-11-20 01:02:03Z"),
    ("activation", "verified_at_utc", "2026-11-20Z"),
    ("config", "bootstrap_record_sha256", "A" * 64),
    ("activation", "config_sha256", "a" * 63), ("activation", "record_sha256", "g" * 64),
    ("locator", "activation_sha256", "a" * 64 + "\n"), ("locator", "activation_path", "relative"),
    ("config", "root", "/relative/../alias"), ("record", "path_decision_id", "\ud800"),
    ("record", "tool", {"path": "test", "sha256": "a" * 64, "git_commit": 42}),
    ("record", "tool", {"path": "test", "sha256": "A" * 64, "git_commit": "rev"}),
    ("record", "tool", {"path": "test", "sha256": "a" * 64, "git_commit": "rev", "extra": 1}),
    ("record", "tool", {"path": "test", "sha256": "a" * 64}),
])
def test_documents_reject_invalid_field_values(tmp_path, kind, field, value):
    parse = _require_ledger_behavior("parse_document")
    encode = _require_ledger_behavior("encode_document")
    payload = dict(_document_examples(tmp_path)[kind], **{field: value})
    with pytest.raises(ValueError):
        parse(kind, json.dumps(payload).encode())
    with pytest.raises(ValueError):
        encode(kind, payload)


def test_documents_reject_duplicate_key_inside_tool(tmp_path):
    parse = _require_ledger_behavior("parse_document")
    raw = json.dumps(_document_examples(tmp_path)["record"]).encode()
    raw = raw.replace(b'"tool": {', b'"tool": {"path": "duplicate",')
    with pytest.raises(ValueError, match="duplicate"):
        parse("record", raw)


def _fixture_document(path, payload):
    """검증기와 독립적으로 합성 문서 바이트와 시험 기대 SHA를 만든다."""
    content = json.dumps(payload, ensure_ascii=False).encode()
    path.write_bytes(content)
    path.chmod(0o600)
    return sha256(content).hexdigest()


@pytest.fixture
def synthetic_ledger(tmp_path):
    """격리된 합성 namespace에 분리된 네 경로를 준비한다."""
    docs = _document_examples(tmp_path)
    root = tmp_path / "root"
    root.mkdir(mode=0o700)
    paths = {
        "root": root, "record": root / "bootstrap-record.json", "config": tmp_path / "config",
        "activation": tmp_path / "activation", "locator": tmp_path / "locator",
    }

    def write_chain():
        """바이트 기대값과 identity가 서로 연결된 시험 데이터를 쓴다."""
        docs["config"]["bootstrap_record_sha256"] = _fixture_document(paths["record"], docs["record"])
        config_sha = _fixture_document(paths["config"], docs["config"])
        info = root.stat()
        docs["activation"].update(config_sha256=config_sha, root_dev=info.st_dev, root_ino=info.st_ino,
                                  record_sha256=docs["config"]["bootstrap_record_sha256"])
        docs["locator"]["activation_sha256"] = _fixture_document(paths["activation"], docs["activation"])
        _fixture_document(paths["locator"], docs["locator"])

    write_chain()
    common = {
        "config_path": str(paths["config"]), "path_decision_id": docs["config"]["path_decision_id"],
        "protected_sets": _synthetic_policy(tmp_path), "code_root": str(tmp_path / "synthetic-code"),
    }
    return {
        "docs": docs, "paths": paths, "write_chain": write_chain,
        "activated": dict(common, locator_path=str(paths["locator"])),
        "installed": dict(
            common, root_path=str(root), expected_config_sha256=docs["activation"]["config_sha256"],
            expected_record_sha256=docs["activation"]["record_sha256"],
            expected_root_dev=docs["activation"]["root_dev"], expected_root_ino=docs["activation"]["root_ino"],
        ),
    }


def test_verify_installed_holds_root_fd_until_context_exit(synthetic_ledger):
    verify = _require_ledger_behavior("verify_installed_bootstrap")
    paths, context = synthetic_ledger["paths"], synthetic_ledger["installed"]
    paths["locator"].unlink()
    paths["activation"].unlink()
    with verify(context) as verified:
        fd = verified["root_fd"]
        info = os.fstat(fd)
        assert (info.st_dev, info.st_ino) == (context["expected_root_dev"], context["expected_root_ino"])
        assert verified["record_sha256"] == context["expected_record_sha256"]
        assert verified["config_sha256"] == context["expected_config_sha256"]
    with pytest.raises(OSError):
        os.fstat(fd)
    assert not paths["locator"].exists() and not paths["activation"].exists()


@pytest.mark.parametrize("fault", ["root_temp", "config_temp", "record_sha", "config_sha", "dev", "ino",
                                   "config_mode", "root_mode", "record_uid", "decision"])
def test_verify_installed_rejects_inconsistent_preissue_state(synthetic_ledger, fault):
    verify = _require_ledger_behavior("verify_installed_bootstrap")
    paths, context = synthetic_ledger["paths"], synthetic_ledger["installed"]
    if fault in {"root_temp", "config_temp"}:
        parent = paths["root"] if fault == "root_temp" else paths["config"].parent
        (parent / ".ledger-synthetic.tmp").touch()
    elif fault in {"record_sha", "config_sha"}:
        context["expected_" + fault + "256"] = "0" * 64
    elif fault in {"dev", "ino"}:
        context["expected_root_" + fault] += 1
    elif fault in {"config_mode", "root_mode"}:
        paths[fault.removesuffix("_mode")].chmod(0o700 if fault == "config_mode" else 0o750)
    elif fault == "record_uid":
        record = synthetic_ledger["docs"]["record"]
        record["uid"] += 1
        synthetic_ledger["write_chain"]()
        context["expected_record_sha256"] = synthetic_ledger["docs"]["activation"]["record_sha256"]
        context["expected_config_sha256"] = synthetic_ledger["docs"]["activation"]["config_sha256"]
    else:
        context["path_decision_id"] = "다른 결정"
    with pytest.raises((ValueError, OSError)):
        with verify(context):
            pytest.fail("부적합한 선행 설치가 노출됐습니다")


def test_verify_activated_opens_fixed_chain_and_keeps_root_pinned(synthetic_ledger, monkeypatch):
    verify = _require_ledger_behavior("verify_activated_ledger")
    paths, context = synthetic_ledger["paths"], synthetic_ledger["activated"]
    marker = "allowance-" + sha256("합성 허용".encode()).hexdigest() + ".json"
    (paths["root"] / marker).write_bytes(b"synthetic-marker")
    actual_open = os.open
    events = []
    by_name = {path.name for path in paths.values()}

    def observe_open(name, flags, *args, **kwargs):
        """문서와 root가 dirfd 및 no-follow로 열리는 순서를 기록한다."""
        if name in by_name:
            assert flags & os.O_NOFOLLOW and flags & os.O_CLOEXEC
            assert not flags & (os.O_RDWR | os.O_WRONLY | os.O_CREAT)
            assert kwargs["dir_fd"] >= 0
            events.append(name)
        return actual_open(name, flags, *args, **kwargs)

    context["root_path"] = str(paths["root"].parent / "ignore")
    with monkeypatch.context() as patch:
        patch.chdir(paths["root"])
        patch.setattr(ledger.os, "open", observe_open)
        with verify(context) as verified:
            assert events == [paths[k].name for k in ("locator", "activation", "config", "root", "record")]
            assert verified["root_path"] == str(paths["root"])
            assert verified["activation_sha256"] == synthetic_ledger["docs"]["locator"]["activation_sha256"]
            fd = verified["root_fd"]
            paths["root"].rename(paths["root"].with_suffix(".held"))
            paths["root"].mkdir(mode=0o700)
            assert os.stat(marker, dir_fd=fd).st_size == len(b"synthetic-marker")
    with pytest.raises(OSError):
        os.fstat(fd)


@pytest.mark.parametrize("fault", [
    "locator_missing", "activation_missing", "config_missing", "root_missing", "record_missing",
    "locator_bom", "activation_bom_rehashed", "config_bom_rehashed", "activation_digest", "config_digest",
    "record_digest", "root_dev", "root_ino", "decision", "activation_config_path", "activation_root_path",
    "activation_record_sha", "root_symlink", "record_symlink", "config_symlink", "record_fifo",
    "locator_mode", "activation_mode", "config_mode", "record_mode", "root_mode",
    "record_uid_rehashed", "record_schema_rehashed", "record_type_rehashed", "record_root_rehashed",
    "record_config_rehashed", "record_decision_rehashed", "wrong_owner", "protected_root",
    "protected_config", "protected_activation", "protected_locator", "marker_record_tamper",
])
def test_verify_activated_rejects_bad_chain_without_mutation(synthetic_ledger, fault, monkeypatch):
    verify = _require_ledger_behavior("verify_activated_ledger")
    paths, docs = synthetic_ledger["paths"], synthetic_ledger["docs"]
    context = synthetic_ledger["activated"]
    kind, _, action = fault.partition("_")
    if action == "missing":
        paths[kind].rename(paths[kind].with_suffix(".hidden"))
    elif action == "symlink":
        moved = paths[kind].with_suffix(".moved")
        paths[kind].rename(moved)
        paths[kind].symlink_to(moved)
    elif action == "mode":
        paths[kind].chmod(0o755 if kind == "root" else 0o644)
    elif fault == "record_fifo":
        paths["record"].unlink()
        os.mkfifo(paths["record"], mode=0o600)
    elif fault in {"locator_bom", "activation_digest", "config_digest", "record_digest", "marker_record_tamper"}:
        if fault == "marker_record_tamper":
            (paths["root"] / ("allowance-" + "0" * 64 + ".json")).touch()
            kind = "record"
        paths[kind].write_bytes(b"\xef\xbb\xbf" + paths[kind].read_bytes())
    elif fault in {"activation_bom_rehashed", "config_bom_rehashed"}:
        raw = b"\xef\xbb\xbf" + paths[kind].read_bytes()
        paths[kind].write_bytes(raw)
        if kind == "config":
            docs["activation"]["config_sha256"] = sha256(raw).hexdigest()
            docs["locator"]["activation_sha256"] = _fixture_document(paths["activation"], docs["activation"])
        else:
            docs["locator"]["activation_sha256"] = sha256(raw).hexdigest()
        _fixture_document(paths["locator"], docs["locator"])
    elif fault.startswith("protected_"):
        context["protected_sets"]["temp_roots"].append(str(paths[action]))
    elif fault == "wrong_owner":
        actual_fstat = os.fstat
        activation_info = paths["activation"].stat()

        def fstat(fd):
            """활성화 파일을 연 fd의 uid 불일치를 주입한다."""
            info = actual_fstat(fd)
            if (info.st_dev, info.st_ino) == (activation_info.st_dev, activation_info.st_ino):
                fields = list(info)
                fields[4] = os.getuid() + 1
                return os.stat_result(fields)
            return info

        monkeypatch.setattr(ledger.os, "fstat", fstat)
    elif action.endswith("_rehashed"):
        field, value = {
            "uid": ("uid", os.getuid() + 1), "schema": ("schema", "unsupported"), "type": ("uid", True),
            "root": ("root", str(paths["root"].with_suffix(".other"))),
            "config": ("config_path", str(paths["config"].with_suffix(".other"))),
            "decision": ("path_decision_id", "다른 기록 결정"),
        }[action.removesuffix("_rehashed")]
        docs["record"][field] = value
        synthetic_ledger["write_chain"]()
    else:
        field, value = {
            "root_dev": ("root_dev", docs["activation"]["root_dev"] + 1),
            "root_ino": ("root_ino", docs["activation"]["root_ino"] + 1),
            "decision": ("path_decision_id", "다른 활성화 결정"),
            "activation_config_path": ("config_path", str(paths["config"].with_suffix(".other"))),
            "activation_root_path": ("root_path", str(paths["root"].with_suffix(".other"))),
            "activation_record_sha": ("record_sha256", "0" * 64),
        }[fault]
        docs["activation"][field] = value
        docs["locator"]["activation_sha256"] = _fixture_document(paths["activation"], docs["activation"])
        _fixture_document(paths["locator"], docs["locator"])
    base = paths["root"].parent

    def snapshot():
        """합성 namespace의 이름과 메타데이터를 읽는다."""
        return sorted((p.relative_to(base), p.lstat().st_ino, p.lstat().st_mtime_ns, p.lstat().st_mode)
                      for p in base.rglob("*"))

    before = snapshot()
    with pytest.raises((ValueError, OSError)):
        with verify(context):
            pytest.fail("검증이 끊긴 ledger가 노출됐습니다")
    assert snapshot() == before


@pytest.mark.parametrize("api, mode", [
    ("verify_installed_bootstrap", "installed"), ("verify_activated_ledger", "activated"),
])
def test_verify_preserves_primary_when_root_fd_close_fails(synthetic_ledger, monkeypatch, api, mode):
    verify = _require_ledger_behavior(api)
    real_close = os.close
    root_fd = None
    primary = RuntimeError("synthetic-primary")
    events = []

    def close(fd):
        """root fd를 실제로 닫고 추가 정리 예외를 한 번 발생시킨다."""
        real_close(fd)
        if fd == root_fd:
            events.append(fd)
            raise PermissionError("synthetic-cleanup")

    with monkeypatch.context() as patch:
        patch.setattr(ledger.os, "close", close)
        with pytest.raises(RuntimeError) as caught:
            with verify(synthetic_ledger[mode]) as verified:
                root_fd = verified["root_fd"]
                raise primary
    assert caught.value is primary and events == [root_fd]
    assert primary.ledger_io_state["cleanup_error_types"] == ["PermissionError"]
    with pytest.raises(OSError):
        os.fstat(root_fd)


def test_verify_activated_copies_context_before_opening_locator(synthetic_ledger, monkeypatch):
    verify = _require_ledger_behavior("verify_activated_ledger")
    context, paths = synthetic_ledger["activated"], synthetic_ledger["paths"]
    real_open = os.open

    def open_then_mutate(name, *args, **kwargs):
        """파일을 열기 시작한 뒤 호출자가 넘긴 입력을 바꾼다."""
        fd = real_open(name, *args, **kwargs)
        if name == paths["locator"].name:
            context["config_path"] = str(paths["config"].with_suffix(".changed"))
            context["protected_sets"]["temp_roots"].append(str(paths["root"]))
        return fd

    monkeypatch.setattr(ledger.os, "open", open_then_mutate)
    with verify(context) as verified:
        assert verified["config_path"] == str(paths["config"])


def test_policy_does_not_apply_a2_order_or_uniqueness_requirements(tmp_path):
    protected = _synthetic_policy(tmp_path)
    protected["temp_roots"] = [str(tmp_path / name) for name in ("z-temp", "a-temp", "z-temp")]
    code_root = str(tmp_path / "synthetic-code")
    ledger.validate_protected_paths([str(tmp_path / "other")], protected_sets=protected, code_root=code_root)
    protected["temp_roots"] = ["/"]
    with pytest.raises(ValueError, match="protected"):
        ledger.validate_protected_paths([str(tmp_path / "other")], protected_sets=protected, code_root=code_root)


@pytest.mark.parametrize("fault", ["symlink_parent", "writable_parent"])
def test_verify_activated_checks_fixed_locator_parent(synthetic_ledger, fault):
    context, paths = synthetic_ledger["activated"], synthetic_ledger["paths"]
    base = paths["locator"].parent
    parent = base / "locator-parent"
    if fault == "symlink_parent":
        parent.symlink_to(base, target_is_directory=True)
    else:
        parent.mkdir(mode=0o700)
        paths["locator"].rename(parent / paths["locator"].name)
        parent.chmod(0o770)
    context["locator_path"] = str(parent / paths["locator"].name)
    with pytest.raises(OSError):
        with ledger.verify_activated_ledger(context):
            pytest.fail("부적합한 경로의 locator가 노출됐습니다")


def test_verify_activated_rejects_root_name_replacement_during_record_check(synthetic_ledger, monkeypatch):
    context, paths = synthetic_ledger["activated"], synthetic_ledger["paths"]
    real_open = os.open
    moved = paths["root"].with_suffix(".held")

    def open_then_replace_root(name, *args, **kwargs):
        """기록 fd가 속한 root를 다른 디렉터리로 바꿔치기한다."""
        fd = real_open(name, *args, **kwargs)
        if name == paths["record"].name:
            paths["root"].rename(moved)
            paths["root"].mkdir(mode=0o700)
        return fd

    monkeypatch.setattr(ledger.os, "open", open_then_replace_root)
    with pytest.raises(OSError, match="identity"):
        with ledger.verify_activated_ledger(context):
            pytest.fail("교체된 이름을 가진 root가 노출됐습니다")
    assert (moved / paths["record"].name).is_file()
    assert not list(paths["root"].iterdir())


@pytest.fixture
def a3_preissue_ledger(synthetic_ledger):
    """발급 전 상태를 시험할 수 있도록 합성 활성화 문서와 locator를 치운다."""
    paths = synthetic_ledger["paths"]
    paths["activation"].unlink()
    paths["locator"].unlink()
    return synthetic_ledger


def _a3_namespace_snapshot(base):
    """특수 파일을 열거나 링크를 따라가지 않고 이름·상태·일반 파일 바이트를 읽는다."""
    snapshot = {}
    for path in base.rglob("*"):
        info = path.lstat()
        data = None
        if stat.S_ISREG(info.st_mode):
            data = path.read_bytes()
        elif stat.S_ISLNK(info.st_mode):
            data = os.readlink(path)
        snapshot[path.relative_to(base)] = (info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, data)
    return snapshot


@pytest.mark.parametrize("location", ["root", "config_parent"])
@pytest.mark.parametrize("entry_type", ["regular", "symlink", "broken_symlink", "fifo", "directory"])
def test_a3_preissue_rejects_every_matching_entry_without_opening_or_mutation(
    a3_preissue_ledger, monkeypatch, location, entry_type,
):
    """두 fd에서 일치하는 이름은 객체 종류나 귀속에 관계없이 보존하고 거부한다."""
    paths = a3_preissue_ledger["paths"]
    base = paths["config"].parent
    directory = paths["root"] if location == "root" else base
    entry = directory / ".ledger-unattributed.tmp"
    if entry_type == "regular":
        entry.write_bytes(b"synthetic-residue\x00")
    elif entry_type == "symlink":
        entry.symlink_to(paths["record"])
    elif entry_type == "broken_symlink":
        entry.symlink_to(base / "missing-synthetic-target")
    elif entry_type == "fifo":
        os.mkfifo(entry, mode=0o600)
    else:
        entry.mkdir(mode=0o700)
        (entry / "payload").write_bytes(b"synthetic-directory-residue")

    before = _a3_namespace_snapshot(base)
    target_info = directory.stat()
    actual_open, actual_listdir = os.open, os.listdir
    scans = []

    def read_only_open(name, flags, *args, **kwargs):
        """임시 엔트리 이름이나 쓰기 플래그로 열려고 하면 검증기를 중단한다."""
        assert Path(name).name != entry.name
        assert not flags & (os.O_RDWR | os.O_WRONLY | os.O_CREAT | os.O_TRUNC)
        return actual_open(name, flags, *args, **kwargs)

    def listdir(fd):
        """경로 문자열 대신 열린 디렉터리 fd를 열거하는지 확인한다."""
        assert type(fd) is int
        info = os.fstat(fd)
        scans.append((info.st_dev, info.st_ino))
        return actual_listdir(fd)

    def deny_mutation(*_args, **_kwargs):
        """실패 뒤 자동 삭제·이동·생성은 한 번도 허용하지 않는다."""
        pytest.fail("발급 전 검증 중 파일 변경 시도")

    with monkeypatch.context() as patch:
        patch.setattr(ledger.os, "open", read_only_open)
        patch.setattr(ledger.os, "listdir", listdir)
        for name in ("mkdir", "unlink", "remove", "rmdir", "rename", "replace", "link"):
            patch.setattr(ledger.os, name, deny_mutation)
        with pytest.raises(ValueError, match="ledger_bootstrap_temp_present"):
            with ledger.verify_installed_bootstrap(a3_preissue_ledger["installed"]):
                pytest.fail("임시 엔트리가 남은 설치를 발급 단계에 넘겼습니다")

    assert (target_info.st_dev, target_info.st_ino) in scans
    assert _a3_namespace_snapshot(base) == before


@pytest.mark.parametrize("location", ["root", "config_parent"])
def test_a3_preissue_preserves_enumeration_failure_and_cleanup_diagnostic(
    a3_preissue_ledger, monkeypatch, location,
):
    """fd 열거 실패를 빈 목록으로 간주하지 않고 최초 예외와 정리 오류를 보존한다."""
    paths = a3_preissue_ledger["paths"]
    base = paths["config"].parent
    directory = paths["root"] if location == "root" else base
    target = directory.stat()
    before = _a3_namespace_snapshot(base)
    primary = OSError("synthetic-enumeration-failure")
    actual_close, actual_listdir = os.close, os.listdir
    failed_fds, closed_fds = [], []

    def listdir(fd):
        """선택한 디렉터리 fd에서만 열거 오류를 주입한다."""
        assert type(fd) is int
        info = os.fstat(fd)
        if (info.st_dev, info.st_ino) == (target.st_dev, target.st_ino):
            failed_fds.append(fd)
            raise primary
        return actual_listdir(fd)

    def close(fd):
        """열거에 실패한 fd를 실제로 닫고 별도의 정리 오류를 주입한다."""
        actual_close(fd)
        if fd in failed_fds:
            closed_fds.append(fd)
            raise PermissionError("synthetic-close-after-enumeration")

    with monkeypatch.context() as patch:
        patch.setattr(ledger.os, "listdir", listdir)
        patch.setattr(ledger.os, "close", close)
        with pytest.raises(OSError) as caught:
            with ledger.verify_installed_bootstrap(a3_preissue_ledger["installed"]):
                pytest.fail("열거에 실패한 설치를 발급 단계에 넘겼습니다")

    assert caught.value is primary
    assert len(failed_fds) == 1 and closed_fds == failed_fds
    assert primary.ledger_io_state["cleanup_error_types"] == ["PermissionError"]
    with pytest.raises(OSError):
        os.fstat(failed_fds[0])
    assert _a3_namespace_snapshot(base) == before


def test_a3_preissue_accepts_when_both_directories_lack_matching_names(a3_preissue_ledger):
    """접두사 또는 접미사만 일치하는 이름을 보존한 채 검증을 완료한다."""
    paths = a3_preissue_ledger["paths"]
    base = paths["config"].parent
    (paths["root"] / ".ledger-synthetic.txt").write_bytes(b"synthetic-nonmatch")
    (base / "synthetic.tmp").write_bytes(b"synthetic-nonmatch")
    before = _a3_namespace_snapshot(base)

    with ledger.verify_installed_bootstrap(a3_preissue_ledger["installed"]) as verified:
        assert verified["root_path"] == str(paths["root"])
    assert _a3_namespace_snapshot(base) == before


@pytest.fixture
def a2_parser_documents():
    """실제 파일에 연결되지 않은 A2 문서와 독립 프로젝트 기준을 제공한다."""
    return {
        "path_decision": {
            "schema": "elp-calibration-ledger-path-decision/v1",
            "decision_id": "합성-경로",
            "decided_at_utc": "2026-11-20T01:02:03Z",
            "root_path": "/synthetic-a2/output/root",
            "config_path": "/synthetic-a2/output/config",
            "activation_path": "/synthetic-a2/output/activation",
            "locator_path": "/synthetic-a2/output/locator",
            "protected_checkout_roots": ["/synthetic-a2/checkout", "/synthetic-a2/checkout-second"],
            "protected_lake_roots": ["/synthetic-a2/lake"],
            "hermes_cache_roots": ["/synthetic-a2/cache"],
            "temp_roots": ["/synthetic-a2/temp"],
            "lake_root_source": {
                "env_file": "/synthetic-a2/checkout/.env",
                "anchor_dir": "/synthetic-a2/checkout",
                "raw_value": "../lake/./",
            },
        },
        "deployment_trust": {
            "schema": "elp-calibration-trust/v1",
            "path_decision_path": "/synthetic-a2/review/path-decision.json",
            "path_decision_sha256": "c" * 64,
            "locator_path": "/synthetic-a2/output/locator",
        },
        "project_basis": {
            "path_decision_path": "/synthetic-a2/review/path-decision.json",
            "path_decision_sha256": "c" * 64,
            "locator_path": "/synthetic-a2/output/locator",
        },
    }


@pytest.mark.parametrize("kind", ["path_decision", "deployment_trust"])
def test_a2_parser_round_trips_strict_utf8_json(a2_parser_documents, kind):
    payload = a2_parser_documents[kind]
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    expected = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")) + "\n"
    assert ledger.parse_document(kind, raw) == payload
    assert ledger.encode_document(kind, payload) == expected.encode("utf-8")
    assert payload == json.loads(raw)


@pytest.mark.parametrize("kind", ["path_decision", "deployment_trust"])
def test_a2_parser_rejects_strict_json_and_schema_violations(a2_parser_documents, kind):
    payload = a2_parser_documents[kind]
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    for invalid in (
        b"\xef\xbb\xbf" + raw,
        raw.decode().encode("utf-16"),
        raw.replace(b'": "', b'": "\xff', 1),
        b'{"schema":null,' + raw[1:],
        raw.replace(b'": "', b'": NaN, "other": "', 1),
        raw.replace(b'": "', b'": Infinity, "other": "', 1),
        raw.decode(),
        bytearray(raw),
    ):
        with pytest.raises(ValueError):
            ledger.parse_document(kind, invalid)

    variants = [{**payload, "extra": True}, {**payload, "schema": "not-approved"}]
    variants.extend({name: payload[name] for name in payload if name != key} for key in payload)
    for invalid in variants:
        with pytest.raises(ValueError):
            ledger.parse_document(kind, json.dumps(invalid).encode())
        with pytest.raises(ValueError):
            ledger.encode_document(kind, invalid)


def test_a2_parser_rejects_duplicate_nested_source_key(a2_parser_documents):
    raw = json.dumps(a2_parser_documents["path_decision"]).encode()
    raw = raw.replace(b'"raw_value":', br'"raw_value": "unused", "raw\u005fvalue":')
    with pytest.raises(ValueError, match="duplicate"):
        ledger.parse_document("path_decision", raw)


@pytest.mark.parametrize("raw_value", ["../lake/./", "/synthetic-a2//lake/./", "//synthetic-a2/lake"])
def test_a2_parser_normalizes_lake_source_lexically_and_preserves_raw(
    a2_parser_documents, monkeypatch, tmp_path, raw_value,
):
    decision = a2_parser_documents["path_decision"]
    decision["lake_root_source"]["raw_value"] = raw_value
    raw = json.dumps(decision).encode()
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("LAKE_ROOT", "/synthetic-a2/different")
    monkeypatch.setattr(sys, "argv", ["synthetic", "--path-decision", "/synthetic-a2/different"])

    def deny_lookup(*_args, **_kwargs):
        pytest.fail("정적 검증 중 파일 또는 환경 조회 시도")

    with monkeypatch.context() as patch:
        patch.setattr("builtins.open", deny_lookup)
        for name in ("open", "stat", "lstat", "getcwd", "getenv", "readlink", "mkdir"):
            patch.setattr(ledger.os, name, deny_lookup)
        parsed = ledger.parse_document("path_decision", raw)
        encoded = ledger.encode_document("path_decision", decision)
    assert parsed == json.loads(encoded) == json.loads(raw)
    assert parsed["lake_root_source"]["raw_value"] == raw_value


@pytest.mark.parametrize("group", [
    "protected_checkout_roots", "protected_lake_roots", "hermes_cache_roots", "temp_roots",
])
def test_a2_parser_requires_nonempty_sorted_unique_canonical_root_lists(a2_parser_documents, group):
    decision = a2_parser_documents["path_decision"]
    path = decision[group][0]
    for invalid in (
        [], [path + "-z", path], [path, path], [path, True],
        [path[1:]], [path + "/"], [path + "/../elsewhere"], [path + "//sub"], [path + "/./sub"],
    ):
        payload = {**decision, group: invalid}
        with pytest.raises(ValueError):
            ledger.parse_document("path_decision", json.dumps(payload).encode())
        with pytest.raises(ValueError):
            ledger.encode_document("path_decision", payload)
    with pytest.raises(ValueError):
        ledger.encode_document("path_decision", {**decision, group: (path,)})


@pytest.mark.parametrize(("field", "value"), [
    ("decision_id", False),
    ("decided_at_utc", "2026-11-20T01:02:03+00:00"),
    ("decided_at_utc", "2026-02-30T01:02:03Z"),
    ("root_path", "relative"),
    ("config_path", "/synthetic-a2/./config"),
    ("activation_path", "/synthetic-a2/activation/"),
    ("locator_path", "/synthetic-a2/locator\0"),
])
def test_a2_parser_rejects_invalid_decision_scalar(a2_parser_documents, field, value):
    payload = {**a2_parser_documents["path_decision"], field: value}
    with pytest.raises(ValueError):
        ledger.parse_document("path_decision", json.dumps(payload).encode())
    with pytest.raises(ValueError):
        ledger.encode_document("path_decision", payload)


@pytest.mark.parametrize("update", [
    {"env_file": "/synthetic-a2/checkout-second/.env"},
    {"env_file": "/synthetic-a2/checkout/.env.example"},
    {"env_file": "/synthetic-a2/checkout/sub/.env", "anchor_dir": "/synthetic-a2/checkout/sub"},
    {"env_file": "relative/.env"},
    {"anchor_dir": "/synthetic-a2/checkout/."},
    {"raw_value": "../different-lake"},
    {"raw_value": True},
    {"extra": "unexpected"},
])
def test_a2_parser_rejects_invalid_lake_source(a2_parser_documents, update):
    decision = a2_parser_documents["path_decision"]
    payload = {**decision, "lake_root_source": {**decision["lake_root_source"], **update}}
    with pytest.raises(ValueError):
        ledger.parse_document("path_decision", json.dumps(payload).encode())


@pytest.mark.parametrize("key", ["env_file", "anchor_dir", "raw_value"])
def test_a2_parser_rejects_missing_lake_source_key(a2_parser_documents, key):
    decision = a2_parser_documents["path_decision"]
    del decision["lake_root_source"][key]
    with pytest.raises(ValueError):
        ledger.encode_document("path_decision", decision)


@pytest.mark.parametrize("target", ["root_path", "config_path", "activation_path", "locator_path"])
def test_a2_parser_rejects_protected_or_repeated_target_paths(a2_parser_documents, target):
    decision = a2_parser_documents["path_decision"]
    for root in ("/synthetic-a2/checkout", "/synthetic-a2/lake", "/synthetic-a2/cache", "/synthetic-a2/temp"):
        for path in (root, root + "/nested"):
            with pytest.raises(ValueError):
                ledger.parse_document("path_decision", json.dumps({**decision, target: path}).encode())
        assert ledger.parse_document(
            "path_decision", json.dumps({**decision, target: root + "-sibling"}).encode(),
        )[target] == root + "-sibling"
    for other in ("root_path", "config_path", "activation_path", "locator_path"):
        if target != other:
            with pytest.raises(ValueError):
                ledger.encode_document("path_decision", {**decision, target: decision[other]})


@pytest.mark.parametrize(("field", "value"), [
    ("path_decision_path", "relative"),
    ("path_decision_path", "/synthetic-a2//path-decision"),
    ("path_decision_sha256", "A" * 64),
    ("path_decision_sha256", "a" * 63),
    ("path_decision_sha256", True),
    ("locator_path", "/synthetic-a2/../locator"),
])
def test_a2_parser_rejects_invalid_deployment_trust_value(a2_parser_documents, field, value):
    trust = {**a2_parser_documents["deployment_trust"], field: value}
    with pytest.raises(ValueError):
        ledger.parse_document("deployment_trust", json.dumps(trust).encode())
    with pytest.raises(ValueError):
        ledger.encode_document("deployment_trust", trust)


def test_a2_parser_binds_deployment_copy_to_all_three_external_values(a2_parser_documents):
    validate = _require_ledger_behavior("validate_project_binding")
    basis = a2_parser_documents["project_basis"]
    trust = a2_parser_documents["deployment_trust"]
    before = json.dumps(a2_parser_documents, sort_keys=True)
    assert validate(basis, trust) is None
    assert json.dumps(a2_parser_documents, sort_keys=True) == before

    for field, other_value in (
        ("path_decision_path", "/synthetic-a2/review/different-decision.json"),
        ("path_decision_sha256", "e" * 64),
        ("locator_path", "/synthetic-a2/output/different-locator"),
    ):
        with pytest.raises(ValueError):
            validate(basis, {**trust, field: other_value})
        with pytest.raises(ValueError):
            validate({key: value for key, value in basis.items() if key != field}, trust)
    for invalid in (None, {}, trust, {**basis, "path_decision_sha256": True}):
        with pytest.raises(ValueError):
            validate(invalid, trust)
    with pytest.raises(ValueError):
        validate(basis, None)


@pytest.fixture
def a2_binding_documents():
    """A2-2의 소비 문서와 locator 선택 인자를 제공한다."""
    return {
        **_document_examples(Path("/synthetic-a2/output")),
        "locator_path": "/synthetic-a2/output/locator",
    }


def test_a2_parser_accepts_all_decision_bindings_without_mutation(a2_parser_documents, a2_binding_documents):
    validate = _require_ledger_behavior("validate_decision_bindings")
    decision = a2_parser_documents["path_decision"]
    before = json.dumps([decision, a2_binding_documents], sort_keys=True)
    assert validate(decision, **a2_binding_documents) is None
    assert json.dumps([decision, a2_binding_documents], sort_keys=True) == before


@pytest.mark.parametrize(("document", "field", "value"), [
    ("record", "root", "/synthetic-a2/different"),
    ("config", "root", "/synthetic-a2/different"),
    ("activation", "root_path", "/synthetic-a2/different"),
    ("record", "config_path", "/synthetic-a2/different"),
    ("activation", "config_path", "/synthetic-a2/different"),
    ("locator", "activation_path", "/synthetic-a2/different"),
    ("record", "path_decision_id", "다른-경로"),
    ("config", "path_decision_id", "다른-경로"),
    ("activation", "path_decision_id", "다른-경로"),
])
def test_a2_parser_rejects_each_mismatched_decision_document_binding(
    a2_parser_documents, a2_binding_documents, document, field, value,
):
    validate = _require_ledger_behavior("validate_decision_bindings")
    decision = a2_parser_documents["path_decision"]
    a2_binding_documents[document][field] = value
    with pytest.raises(ValueError):
        validate(decision, **a2_binding_documents)
    del a2_binding_documents[document][field]
    with pytest.raises(ValueError):
        validate(decision, **a2_binding_documents)


def test_a2_parser_requires_the_explicit_locator_path(a2_parser_documents, a2_binding_documents):
    validate = _require_ledger_behavior("validate_decision_bindings")
    for value in (None, "/synthetic-a2/different", "/synthetic-a2/output/./locator"):
        a2_binding_documents["locator_path"] = value
        with pytest.raises(ValueError):
            validate(a2_parser_documents["path_decision"], **a2_binding_documents)


@pytest.fixture
def verified_install_document():
    """A6-5 요약의 고정 12개 필드를 외부 JSON과 같은 형태로 제공한다."""
    return {
        "schema": "elp-calibration-ledger-verified-install/v1",
        "activation_decision_id": "VERI-LEDGER-ACT-20261120-001",
        "path_decision_id": "합성-경로",
        "root_path": "/synthetic/root",
        "root_dev": 0,
        "root_ino": 0,
        "config_path": "/synthetic/config",
        "config_sha256": "a" * 64,
        "record_sha256": "b" * 64,
        "tool_sha256": "c" * 64,
        "tool_git_commit": "d" * 40,
        "temp_absent_checked": True,
    }


@pytest.mark.parametrize("git_commit", ["d" * 40, "D" * 40])
def test_verified_install_accepts_exact_external_json(verified_install_document, git_commit):
    """외부 UTF-8 바이트를 보존된 값으로 파싱하고 직렬화도 동일한 스키마를 적용한다."""
    verified_install_document["tool_git_commit"] = git_commit
    raw = json.dumps(verified_install_document, ensure_ascii=False, indent=2).encode("utf-8")
    assert ledger.parse_document("verified_install", raw) == verified_install_document
    assert json.loads(ledger.encode_document("verified_install", verified_install_document)) == verified_install_document


def test_verified_install_requires_each_of_twelve_keys(verified_install_document):
    """모든 필수 키와 미정의 키의 경계에서 정확한 스키마 오류를 요구한다."""
    for key in verified_install_document:
        payload = {name: value for name, value in verified_install_document.items() if name != key}
        with pytest.raises(ValueError, match="^invalid_ledger_document_keys$"):
            ledger.parse_document("verified_install", json.dumps(payload).encode("utf-8"))
    payload = dict(verified_install_document, extra=None)
    with pytest.raises(ValueError, match="^invalid_ledger_document_keys$"):
        ledger.parse_document("verified_install", json.dumps(payload).encode("utf-8"))


@pytest.mark.parametrize(("field", "value", "message"), [
    ("schema", "elp-calibration-ledger-verified-install/v2", "unsupported_ledger_document_schema"),
    ("activation_decision_id", "VERI-LEDGER-ACT-２０２６１１２０-001", "invalid_ledger_activation_decision_id"),
    ("activation_decision_id", "VERI-LEDGER-ACT-20261120-01", "invalid_ledger_activation_decision_id"),
    ("activation_decision_id", "VERI-LEDGER-ACT-20261120-001\n", "invalid_ledger_activation_decision_id"),
    ("activation_decision_id", False, "invalid_ledger_activation_decision_id"),
    ("path_decision_id", 42, "invalid_ledger_string"),
    ("path_decision_id", "\ud800", "invalid_ledger_string"),
    ("root_path", "synthetic/root", "invalid_ledger_absolute_path"),
    ("config_path", "/synthetic/../config", "invalid_ledger_leaf_name"),
    ("root_dev", True, "invalid_ledger_integer"),
    ("root_ino", 1.0, "invalid_ledger_integer"),
    ("config_sha256", "A" * 64, "invalid_ledger_sha256"),
    ("record_sha256", "b" * 63, "invalid_ledger_sha256"),
    ("tool_sha256", None, "invalid_ledger_sha256"),
    ("tool_git_commit", "G" * 40, "invalid_ledger_git_commit"),
    ("tool_git_commit", "d" * 39, "invalid_ledger_git_commit"),
    ("tool_git_commit", 1, "invalid_ledger_git_commit"),
    ("temp_absent_checked", False, "invalid_ledger_temp_absent_checked"),
    ("temp_absent_checked", 1, "invalid_ledger_temp_absent_checked"),
    ("temp_absent_checked", "true", "invalid_ledger_temp_absent_checked"),
])
def test_verified_install_rejects_invalid_field(verified_install_document, field, value, message):
    """정확한 타입·형식과 true 전용 필드를 강제한다."""
    payload = dict(verified_install_document, **{field: value})
    with pytest.raises(ValueError, match=f"^{message}$"):
        ledger.parse_document("verified_install", json.dumps(payload).encode("utf-8"))


@pytest.mark.parametrize(("variant", "message"), [
    ("text", "invalid_ledger_document_bytes"),
    ("bytearray", "invalid_ledger_document_bytes"),
    ("bom", "invalid_ledger_document_bytes"),
    ("utf16", "invalid_ledger_document_json"),
    ("invalid_utf8", "invalid_ledger_document_json"),
    ("duplicate", "duplicate_ledger_document_key"),
    ("nonfinite", "nonfinite_ledger_document_number"),
    ("array", "invalid_ledger_document_keys"),
])
def test_verified_install_requires_strict_raw_bytes(verified_install_document, variant, message):
    """원본 바이트 타입과 UTF-8, JSON 구문 및 디코딩 후 중복 키를 검사한다."""
    source = json.dumps(verified_install_document, ensure_ascii=False)
    raw = source.encode("utf-8")
    invalid = {
        "text": source,
        "bytearray": bytearray(raw),
        "bom": b"\xef\xbb\xbf" + raw,
        "utf16": source.encode("utf-16"),
        "invalid_utf8": raw.replace(b"synthetic", b"\xff"),
        "duplicate": b'{"root\\u005fino": 0,' + raw[1:],
        "nonfinite": raw.replace(b'"root_ino": 0', b'"root_ino": NaN'),
        "array": b"[" + raw + b"]",
    }[variant]
    with pytest.raises(ValueError, match=f"^{message}$"):
        ledger.parse_document("verified_install", invalid)


def test_preissue_exposes_record_from_the_single_verified_fd(synthetic_ledger, monkeypatch):
    """기존 검증 값과 한 번 읽어 검증한 기록을 같은 결과에서 제공한다."""
    record_path = synthetic_ledger["paths"]["root"] / "bootstrap-record.json"
    raw = record_path.read_bytes()
    expected_record = synthetic_ledger["docs"]["record"]
    opened, read = os.open, os.read
    record_fds = []
    chunks = []

    def observe_open(name, flags, *args, **kwargs):
        """실제 record open을 수행하고 상대 fd 획득 횟수를 기록한다."""
        fd = opened(name, flags, *args, **kwargs)
        if name == record_path.name:
            assert kwargs["dir_fd"] is not None
            assert flags & os.O_NOFOLLOW
            record_fds.append(fd)
        return fd

    def observe_read(fd, size):
        """동일 record fd에서 읽은 원본 바이트를 기록한다."""
        chunk = read(fd, size)
        if fd in record_fds:
            chunks.append(chunk)
        return chunk

    with monkeypatch.context() as patch:
        patch.setattr(os, "open", observe_open)
        patch.setattr(os, "read", observe_read)
        with ledger.verify_installed_bootstrap(synthetic_ledger["installed"]) as verified:
            assert verified.get("record") == expected_record
            assert verified["record_sha256"] == sha256(raw).hexdigest()
            assert len(record_fds) == 1
            assert b"".join(chunks) == raw

    with ledger.verify_activated_ledger(synthetic_ledger["activated"]) as verified:
        assert set(verified) == {
            "root_fd", "root_path", "config_path", "path_decision_id", "config_sha256",
            "record_sha256", "root_dev", "root_ino", "locator_path", "activation_path",
            "activation_sha256", "decision_id",
        }

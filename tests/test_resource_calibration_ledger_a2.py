"""합성 JSON과 독립 기대값으로 A2 r2의 파서와 정적 결속을 검증한다."""

from hashlib import sha256
import json
from pathlib import Path
import sys

import pytest

from scripts import resource_calibration_ledger as ledger


PATH_FIELDS = ("root_path", "config_path", "activation_path", "locator_path")
GROUP_FIELDS = ("protected_checkout_roots", "protected_lake_roots", "hermes_cache_roots", "temp_roots")
SOURCE_FIELDS = ("env_file", "anchor_dir", "raw_value")
BASIS_FIELDS = ("path_decision_path", "path_decision_sha256", "locator_path")


@pytest.fixture
def namespace(tmp_path):
    """기본 basetemp와 체크아웃 밖 basetemp에서 같은 합성 경로 구조를 쓴다."""
    base = tmp_path / "absent-fixture"
    return str(base)


def _fixture_bytes(template, namespace):
    """JSON 문자열 조각을 표준 인코더로 이스케이프해 합성 경로를 넣는다."""
    escaped = json.dumps(namespace, ensure_ascii=False)[1:-1]
    return template.replace("@BASE@", escaped).encode("utf-8")


@pytest.fixture
def decision_case(namespace):
    # 승인 문서의 필드와 경로 결속을 원문 JSON과 기대 객체에 각각 명시한다.
    raw = _fixture_bytes(
        """{
  "schema": "elp-calibration-ledger-path-decision/v1",
  "decision_id": "합성 결정",
  "decided_at_utc": "2026-11-20T01:02:03Z",
  "root_path": "@BASE@/outputs/root",
  "config_path": "@BASE@/outputs/config",
  "activation_path": "@BASE@/outputs/activation",
  "locator_path": "@BASE@/outputs/locator",
  "protected_checkout_roots": ["@BASE@/checkout-a", "@BASE@/checkout-b"],
  "protected_lake_roots": ["@BASE@/lake-a", "@BASE@/lake-b"],
  "hermes_cache_roots": ["@BASE@/cache-a", "@BASE@/cache-b"],
  "temp_roots": ["@BASE@/temp-a", "@BASE@/temp-b"],
  "lake_root_source": {
    "env_file": "@BASE@/checkout-a/.env",
    "anchor_dir": "@BASE@/checkout-a",
    "raw_value": "../lake-a/./unused/.."
  }
}""",
        namespace,
    )
    expected = {
        "schema": "elp-calibration-ledger-path-decision/v1",
        "decision_id": "합성 결정",
        "decided_at_utc": "2026-11-20T01:02:03Z",
        "root_path": f"{namespace}/outputs/root",
        "config_path": f"{namespace}/outputs/config",
        "activation_path": f"{namespace}/outputs/activation",
        "locator_path": f"{namespace}/outputs/locator",
        "protected_checkout_roots": [f"{namespace}/checkout-a", f"{namespace}/checkout-b"],
        "protected_lake_roots": [f"{namespace}/lake-a", f"{namespace}/lake-b"],
        "hermes_cache_roots": [f"{namespace}/cache-a", f"{namespace}/cache-b"],
        "temp_roots": [f"{namespace}/temp-a", f"{namespace}/temp-b"],
        "lake_root_source": {
            "env_file": f"{namespace}/checkout-a/.env",
            "anchor_dir": f"{namespace}/checkout-a",
            "raw_value": "../lake-a/./unused/..",
        },
    }
    return raw, expected


@pytest.fixture
def project_basis(namespace, decision_case):
    """외부 기대 튜플은 손으로 작성한 결정 바이트를 표준 SHA-256으로 고정한다."""
    raw, _ = decision_case
    return {
        "path_decision_path": f"{namespace}/reference/fake-decision.json",
        "path_decision_sha256": sha256(raw).hexdigest(),
        "locator_path": f"{namespace}/outputs/locator",
    }


@pytest.fixture
def deployment_case(namespace, decision_case):
    raw_decision, _ = decision_case
    digest = sha256(raw_decision).hexdigest()
    raw = _fixture_bytes(
        """{
  "schema": "elp-calibration-trust/v1",
  "path_decision_path": "@BASE@/reference/fake-decision.json",
  "path_decision_sha256": "@SHA@",
  "locator_path": "@BASE@/outputs/locator"
}""".replace("@SHA@", digest),
        namespace,
    )
    expected = {
        "schema": "elp-calibration-trust/v1",
        "path_decision_path": f"{namespace}/reference/fake-decision.json",
        "path_decision_sha256": digest,
        "locator_path": f"{namespace}/outputs/locator",
    }
    return raw, expected


@pytest.fixture(params=["path_decision", "deployment_trust"])
def document_case(request, decision_case, deployment_case):
    case = decision_case if request.param == "path_decision" else deployment_case
    return request.param, *case


def test_manual_json_parses_to_exact_fields(document_case):
    kind, raw, expected = document_case
    try:
        parsed = ledger.parse_document(kind, raw)
    except ValueError as error:
        pytest.fail(f"{kind} 계약의 정상 합성 JSON을 거부했습니다 ({error})", pytrace=False)
    assert parsed == expected


def test_encoding_preserves_exact_fields_in_utf8_json(document_case):
    kind, _, expected = document_case
    try:
        encoded = ledger.encode_document(kind, expected)
    except ValueError as error:
        pytest.fail(f"{kind} 계약의 정상 입력을 인코딩하지 못했습니다 ({error})", pytrace=False)
    assert type(encoded) is bytes
    assert encoded.endswith(b"\n")
    assert not encoded.startswith(b"\xef\xbb\xbf")
    assert json.loads(encoded.decode("utf-8")) == expected


def _assert_invalid_payload(kind, payload):
    """동일한 스키마 위반을 파싱과 인코딩 경계에서 각각 거부한다."""
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    with pytest.raises(ValueError):
        ledger.parse_document(kind, raw)
    with pytest.raises(ValueError):
        ledger.encode_document(kind, payload)


@pytest.mark.parametrize("change", ["missing", "extra"])
def test_top_level_keys_are_exact(document_case, change):
    kind, _, expected = document_case
    if change == "missing":
        # 어느 필드도 생략할 수 없어야 한다.
        for field in expected:
            payload = expected.copy()
            del payload[field]
            _assert_invalid_payload(kind, payload)
    else:
        _assert_invalid_payload(kind, {**expected, "unexpected": "합성"})


@pytest.mark.parametrize("change", ["missing", "extra"])
def test_nested_source_keys_are_exact(decision_case, change):
    _, payload = decision_case
    source = payload["lake_root_source"]
    if change == "missing":
        for field in SOURCE_FIELDS:
            changed = source.copy()
            del changed[field]
            _assert_invalid_payload("path_decision", {**payload, "lake_root_source": changed})
    else:
        source["unexpected"] = "합성"
        _assert_invalid_payload("path_decision", payload)


@pytest.mark.parametrize("wrong_schema", ["elp-other/v1", False, 1])
def test_schema_value_and_type_are_exact(document_case, wrong_schema):
    kind, _, payload = document_case
    _assert_invalid_payload(kind, {**payload, "schema": wrong_schema})


@pytest.mark.parametrize("wrong_type", [False, 0, None])
def test_field_types_are_exact(document_case, wrong_type):
    kind, _, payload = document_case
    for field in payload:
        if field != "schema":
            _assert_invalid_payload(kind, {**payload, field: wrong_type})
    if kind == "path_decision":
        for field in SOURCE_FIELDS:
            source = {**payload["lake_root_source"], field: wrong_type}
            _assert_invalid_payload(kind, {**payload, "lake_root_source": source})
        for field in GROUP_FIELDS:
            _assert_invalid_payload(kind, {**payload, field: [wrong_type]})


def test_top_level_array_is_rejected(document_case):
    kind, _, payload = document_case
    _assert_invalid_payload(kind, [payload])


@pytest.mark.parametrize("wrong_timestamp", [
    "2026-11-20T01:02:03+00:00", "2026-11-20T01:02:03", "2026-02-30T01:02:03Z",
])
def test_decision_timestamp_is_utc_with_z(decision_case, wrong_timestamp):
    _, payload = decision_case
    _assert_invalid_payload("path_decision", {**payload, "decided_at_utc": wrong_timestamp})


@pytest.mark.parametrize("wrong_digest", ["A" * 64, "g" * 64, "a" * 63, "a" * 65])
def test_deployment_digest_is_lowercase_sha256(deployment_case, wrong_digest):
    _, payload = deployment_case
    _assert_invalid_payload("deployment_trust", {**payload, "path_decision_sha256": wrong_digest})


@pytest.mark.parametrize("prefix", [b"\xef\xbb\xbf", b"\xff"])
def test_rejects_bom_and_invalid_utf8(document_case, prefix):
    kind, raw, _ = document_case
    with pytest.raises(ValueError):
        ledger.parse_document(kind, prefix + raw)


@pytest.mark.parametrize("input_type", [str, bytearray, memoryview])
def test_parser_requires_raw_bytes(document_case, input_type):
    kind, raw, _ = document_case
    value = raw.decode("utf-8") if input_type is str else input_type(raw)
    with pytest.raises(ValueError):
        ledger.parse_document(kind, value)


@pytest.mark.parametrize("number", [b"NaN", b"Infinity", b"-Infinity"])
def test_rejects_nonfinite_json_tokens(document_case, number):
    kind, raw, _ = document_case
    # 필드명과 객체 구조를 유지하고 필드값만 비유한 토큰으로 바꾼다.
    before_schema, _, after_schema = raw.partition(b'": "')
    _, _, tail = after_schema.partition(b'"')
    invalid = before_schema + b'": ' + number + tail
    with pytest.raises(ValueError):
        ledger.parse_document(kind, invalid)


def test_rejects_duplicate_schema_key(document_case):
    kind, raw, payload = document_case
    duplicated = b'{"schema": ' + json.dumps(payload["schema"]).encode("utf-8") + b"," + raw[1:]
    with pytest.raises(ValueError):
        ledger.parse_document(kind, duplicated)


@pytest.mark.parametrize("key", [b'"raw_value"', br'"raw_\u0076alue"'])
def test_rejects_duplicate_nested_source_key(decision_case, key):
    raw, _ = decision_case
    # 값까지 같아도 디코딩된 객체 키가 중복되면 거부한다.
    original = b'"raw_value": "../lake-a/./unused/.."'
    duplicate = key + b': "../lake-a/./unused/..", ' + original
    assert original in raw
    with pytest.raises(ValueError):
        ledger.parse_document("path_decision", raw.replace(original, duplicate))


@pytest.mark.parametrize("group", GROUP_FIELDS)
@pytest.mark.parametrize("case", ["empty", "unsorted", "duplicate", "string", "tuple"])
def test_protection_groups_require_nonempty_sorted_unique_lists(decision_case, group, case):
    _, payload = decision_case
    first, second = payload[group]
    if case == "tuple":
        # JSON 인코더가 튜플을 배열로 바꾸기 전에 입력 타입을 검사한다.
        with pytest.raises(ValueError):
            ledger.encode_document("path_decision", {**payload, group: (first, second)})
        return
    invalid = {"empty": [], "unsorted": [second, first], "duplicate": [first, first], "string": first}
    _assert_invalid_payload("path_decision", {**payload, group: invalid[case]})


@pytest.mark.parametrize("form", ["relative", "dot", "dotdot", "double-slash", "trailing-slash"])
def test_metadata_paths_must_already_be_canonical_absolute(document_case, namespace, form):
    kind, _, payload = document_case
    invalid = {
        "relative": "relative/path",
        "dot": f"{namespace}/./target",
        "dotdot": f"{namespace}/elsewhere/../target",
        "double-slash": f"{namespace}//target",
        "trailing-slash": f"{namespace}/target/",
    }[form]
    fields = PATH_FIELDS if kind == "path_decision" else ("path_decision_path", "locator_path")
    for field in fields:
        _assert_invalid_payload(kind, {**payload, field: invalid})
    if kind == "path_decision":
        for field in GROUP_FIELDS:
            _assert_invalid_payload(kind, {**payload, field: [invalid]})
        for field in ("env_file", "anchor_dir"):
            source = {**payload["lake_root_source"], field: invalid}
            _assert_invalid_payload(kind, {**payload, "lake_root_source": source})


@pytest.mark.parametrize(("left", "right"), [
    ("root_path", "config_path"), ("root_path", "activation_path"), ("root_path", "locator_path"),
    ("config_path", "activation_path"), ("config_path", "locator_path"), ("activation_path", "locator_path"),
])
def test_all_four_decision_paths_are_distinct(decision_case, left, right):
    _, payload = decision_case
    _assert_invalid_payload("path_decision", {**payload, left: payload[right]})


@pytest.mark.parametrize("field", PATH_FIELDS)
@pytest.mark.parametrize("group", GROUP_FIELDS)
def test_each_decision_path_is_outside_each_protection_group(decision_case, field, group):
    _, payload = decision_case
    # 각 보호 집합의 두 항목 모두에서 경로 자체와 하위 경로를 차단한다.
    for protected in payload[group]:
        for forbidden in (protected, f"{protected}/target"):
            _assert_invalid_payload("path_decision", {**payload, field: forbidden})


def test_protected_path_prefix_alone_is_not_containment(decision_case, namespace):
    _, payload = decision_case
    changed = {**payload, "root_path": f"{namespace}/lake-a-neighbor/root"}
    raw = json.dumps(changed, ensure_ascii=False).encode("utf-8")
    assert ledger.parse_document("path_decision", raw) == changed


@pytest.mark.parametrize("violation", ["different-parent", "anchor-not-checkout", "anchor-is-descendant", "basename"])
def test_source_env_is_bound_to_exact_checkout(decision_case, namespace, violation):
    _, payload = decision_case
    source = payload["lake_root_source"]
    # 나머지 조건은 유지해 각 사례가 별도 결속을 검증하게 한다.
    if violation == "different-parent":
        source["env_file"] = f"{namespace}/checkout-b/.env"
    elif violation == "anchor-not-checkout":
        source["anchor_dir"] = f"{namespace}/outsider"
        source["env_file"] = f"{namespace}/outsider/.env"
    elif violation == "anchor-is-descendant":
        source["anchor_dir"] = f"{namespace}/checkout-a/nested"
        source["env_file"] = f"{namespace}/checkout-a/nested/.env"
        source["raw_value"] = "../../lake-a"
    else:
        source["env_file"] = f"{namespace}/checkout-a/.env.example"
    _assert_invalid_payload("path_decision", payload)


@pytest.mark.parametrize("raw_value", ["lake-a", "../lake-a/child", "../lake-a-neighbor"])
def test_relative_raw_value_requires_exact_lake_membership(decision_case, raw_value):
    _, payload = decision_case
    payload["lake_root_source"]["raw_value"] = raw_value
    _assert_invalid_payload("path_decision", payload)


def test_absolute_raw_value_is_normalized_without_rewriting_it(decision_case, namespace):
    _, payload = decision_case
    payload["lake_root_source"]["raw_value"] = f"{namespace}/lake-b//./unused/.."
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    assert ledger.parse_document("path_decision", raw) == payload
    encoded = ledger.encode_document("path_decision", payload)
    assert json.loads(encoded)["lake_root_source"]["raw_value"] == f"{namespace}/lake-b//./unused/.."


def test_absolute_raw_value_outside_lake_is_rejected(decision_case, namespace):
    _, payload = decision_case
    payload["lake_root_source"]["raw_value"] = f"{namespace}/lake-b/../outsider"
    _assert_invalid_payload("path_decision", payload)


def test_one_entry_per_group_and_second_checkout_anchor_are_allowed(decision_case, namespace):
    _, payload = decision_case
    payload.update({
        "protected_checkout_roots": [f"{namespace}/checkout-b"],
        "protected_lake_roots": [f"{namespace}/lake-b"],
        "hermes_cache_roots": [f"{namespace}/cache-b"],
        "temp_roots": [f"{namespace}/temp-b"],
        "lake_root_source": {
            "env_file": f"{namespace}/checkout-b/.env",
            "anchor_dir": f"{namespace}/checkout-b",
            "raw_value": "../lake-b",
        },
    })
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    assert ledger.parse_document("path_decision", raw) == payload
    assert json.loads(ledger.encode_document("path_decision", payload)) == payload


@pytest.fixture
def peers(namespace):
    """기존 네 문서의 A2-2 비교값은 결정 파서와 독립적으로 지정한다."""
    return {
        "record": {
            "schema": "elp-calibration-ledger-bootstrap/v1",
            "root": f"{namespace}/outputs/root",
            "config_path": f"{namespace}/outputs/config",
            "created_at_utc": "2026-11-20T01:02:04Z",
            "uid": 1000,
            "path_decision_id": "합성 결정",
            "tool": {"path": "scripts/example.py", "sha256": "a" * 64, "git_commit": "e8cb72b9"},
        },
        "config": {
            "schema": "elp-calibration-ledger-config/v1",
            "root": f"{namespace}/outputs/root",
            "bootstrap_record_sha256": "b" * 64,
            "path_decision_id": "합성 결정",
        },
        "activation": {
            "schema": "elp-calibration-ledger-activation/v1",
            "decision_id": "별개의 합성 활성화 ID",
            "path_decision_id": "합성 결정",
            "config_path": f"{namespace}/outputs/config",
            "config_sha256": "c" * 64,
            "record_sha256": "b" * 64,
            "root_path": f"{namespace}/outputs/root",
            "root_dev": 1,
            "root_ino": 2,
            "verified_at_utc": "2026-11-20T01:02:05Z",
        },
        "locator": {
            "schema": "elp-calibration-ledger-locator/v1",
            "activation_path": f"{namespace}/outputs/activation",
            "activation_sha256": "d" * 64,
        },
        "locator_path": f"{namespace}/outputs/locator",
    }


def _binding_api(name):
    """정적 함수 누락을 수집 오류 대신 시험 실패로 표시한다."""
    validate = getattr(ledger, name, None)
    if validate is None:
        pytest.fail(f"{name} 정적 결속이 구현되지 않았습니다", pytrace=False)
    return validate


def test_decision_bindings_accept_all_independent_peer_values(decision_case, peers):
    validate = _binding_api("validate_decision_bindings")
    _, decision = decision_case
    assert validate(decision, **peers) is None


@pytest.mark.parametrize(("document", "field"), [
    ("record", "root"),
    ("config", "root"),
    ("activation", "root_path"),
    ("record", "config_path"),
    ("activation", "config_path"),
    ("locator", "activation_path"),
    ("locator_path", None),
    ("record", "path_decision_id"),
    ("config", "path_decision_id"),
    ("activation", "path_decision_id"),
])
def test_decision_binding_rejects_each_individual_peer_mismatch(
    decision_case, peers, namespace, document, field,
):
    validate = _binding_api("validate_decision_bindings")
    _, decision = decision_case
    altered = f"{namespace}/different"
    if field is None:
        peers[document] = altered
    else:
        peers[document][field] = "다른 합성 결정" if field == "path_decision_id" else altered
    with pytest.raises(ValueError):
        validate(decision, **peers)


def test_project_binding_accepts_independently_supplied_basis(project_basis, deployment_case):
    validate = _binding_api("validate_project_binding")
    _, copy = deployment_case
    assert validate(project_basis, copy) is None


@pytest.mark.parametrize("field", BASIS_FIELDS)
def test_project_binding_rejects_mismatch_in_each_tuple_field(
    project_basis, deployment_case, namespace, field,
):
    validate = _binding_api("validate_project_binding")
    _, copy = deployment_case
    changed = "e" * 64 if field == "path_decision_sha256" else f"{namespace}/different"
    with pytest.raises(ValueError):
        validate(project_basis, {**copy, field: changed})


@pytest.mark.parametrize("field", BASIS_FIELDS)
def test_project_basis_cannot_omit_any_tuple_field(project_basis, deployment_case, field):
    validate = _binding_api("validate_project_binding")
    _, copy = deployment_case
    del project_basis[field]
    with pytest.raises(ValueError):
        validate(project_basis, copy)


def test_project_binding_requires_both_basis_and_deployment_copy(project_basis, deployment_case):
    validate = _binding_api("validate_project_binding")
    _, copy = deployment_case
    for basis in (None, {}, {**project_basis, "schema": "elp-calibration-trust/v1"}):
        with pytest.raises(ValueError):
            validate(basis, copy)
    with pytest.raises(ValueError):
        validate(project_basis, None)


def test_replacement_copy_and_recomputed_hash_cannot_replace_project_basis(
    project_basis, decision_case, deployment_case, namespace,
):
    validate = _binding_api("validate_project_binding")
    raw_decision, _ = decision_case
    _, copy = deployment_case
    replacement_decision = raw_decision.replace(b"/outputs/locator", b"/outputs/replacement-locator")
    replacement_copy = {
        **copy,
        "path_decision_path": f"{namespace}/reference/replacement-decision.json",
        "path_decision_sha256": sha256(replacement_decision).hexdigest(),
        "locator_path": f"{namespace}/outputs/replacement-locator",
    }
    parsed = ledger.parse_document(
        "deployment_trust", json.dumps(replacement_copy).encode("utf-8"),
    )
    assert parsed == replacement_copy
    # 새 결정과 사본이 서로 일치해도 이미 공급된 프로젝트 기대값은 그대로다.
    parsed_decision = ledger.parse_document("path_decision", replacement_decision)
    assert parsed_decision["locator_path"] == f"{namespace}/outputs/replacement-locator"
    with pytest.raises(ValueError):
        validate(project_basis, parsed)
    with pytest.raises(ValueError):
        validate(None, parsed)


def test_parser_and_bindings_use_only_supplied_inputs(
    decision_case, deployment_case, project_basis, peers, tmp_path, monkeypatch,
):
    validate_decision = _binding_api("validate_decision_bindings")
    validate_project = _binding_api("validate_project_binding")
    decision_raw, decision = decision_case
    deployment_raw, copy = deployment_case

    # 합성 문서가 가리키는 .env와 네 대상의 부모는 모두 존재하지 않는다.
    assert not Path(decision["lake_root_source"]["env_file"]).exists()
    for field in PATH_FIELDS:
        assert not Path(decision[field]).parent.exists()
    for key in ("HOME", "TMPDIR", "LAKE_ROOT"):
        monkeypatch.setenv(key, str(tmp_path / "unrelated-ambient"))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", [
        "synthetic", "--path-decision", "unrelated-decision", "--locator", "unrelated-locator",
    ])

    def unexpected_io(*args, **kwargs):
        pytest.fail("순수 파서 또는 정적 결속이 파일시스템에 접근했습니다", pytrace=False)

    # pytest가 임시 경로를 관리하는 구간과 함수 호출 구간을 분리한다.
    with monkeypatch.context() as guarded:
        for operation in ("builtins.open", "io.open", "os.open", "os.stat", "os.lstat", "os.readlink", "os.getcwd"):
            guarded.setattr(operation, unexpected_io)
        for kind, raw, expected in (
            ("path_decision", decision_raw, decision),
            ("deployment_trust", deployment_raw, copy),
        ):
            assert ledger.parse_document(kind, raw) == expected
            assert json.loads(ledger.encode_document(kind, expected)) == expected
        assert validate_decision(decision, **peers) is None
        assert validate_project(project_basis, copy) is None

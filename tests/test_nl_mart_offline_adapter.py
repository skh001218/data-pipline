import pytest

from nl_mart.offline_adapter import (
    MENU_GUIDANCE,
    AdapterRequest,
    BackendError,
    Failure,
    FormatError,
    RawResponse,
    ScriptedAdapter,
    Success,
    run_offline,
)


PROMPT = "응답 형식 확인"
VALID = RawResponse('{"answer": "정상 응답"}')
MALFORMED = RawResponse('{"answer": nope}')
TRUNCATED = RawResponse('{"answer": "잘린 응답')
WRONG_TYPE = RawResponse('{"answer": 123}')


def test_accepts_valid_response_on_first_attempt():
    adapter = ScriptedAdapter([VALID])

    assert run_offline(PROMPT, adapter) == Success("정상 응답")
    assert adapter.requests == (AdapterRequest(PROMPT),)


@pytest.mark.parametrize(
    ("bad_response", "reason"),
    [
        pytest.param(MALFORMED, FormatError.INVALID_JSON, id="malformed-json"),
        pytest.param(TRUNCATED, FormatError.INVALID_JSON, id="truncated-json"),
        pytest.param(WRONG_TYPE, FormatError.SCHEMA_MISMATCH, id="wrong-type"),
        pytest.param(RawResponse('{}'), FormatError.SCHEMA_MISMATCH, id="missing-field"),
        pytest.param(RawResponse('[]'), FormatError.SCHEMA_MISMATCH, id="array-root"),
        pytest.param(
            RawResponse('{"answer":"ok","extra":true}'),
            FormatError.SCHEMA_MISMATCH,
            id="extra-field",
        ),
        pytest.param(
            RawResponse('{"answer":" "}'), FormatError.SCHEMA_MISMATCH, id="blank-answer"
        ),
        pytest.param(
            RawResponse('{"answer":1,"answer":"ok"}'),
            FormatError.INVALID_JSON,
            id="duplicate-field",
        ),
    ],
)
def test_rejects_invalid_response_and_passes_reason_to_repair(bad_response, reason):
    adapter = ScriptedAdapter([bad_response, VALID])

    assert run_offline(PROMPT, adapter) == Success("정상 응답")
    assert adapter.requests == (AdapterRequest(PROMPT), AdapterRequest(PROMPT, reason))


def test_accepts_valid_response_on_second_repair():
    adapter = ScriptedAdapter([MALFORMED, WRONG_TYPE, VALID])

    assert run_offline(PROMPT, adapter) == Success("정상 응답")
    assert adapter.requests == (
        AdapterRequest(PROMPT),
        AdapterRequest(PROMPT, FormatError.INVALID_JSON),
        AdapterRequest(PROMPT, FormatError.SCHEMA_MISMATCH),
    )


def test_requests_human_review_and_guides_to_menu_after_two_failed_repairs():
    adapter = ScriptedAdapter([MALFORMED, TRUNCATED, WRONG_TYPE, VALID])

    result = run_offline(PROMPT, adapter)

    assert result == Failure(FormatError.SCHEMA_MISMATCH)
    assert result.needs_human_review
    assert MENU_GUIDANCE in result.guidance
    assert adapter.requests == (
        AdapterRequest(PROMPT),
        AdapterRequest(PROMPT, FormatError.INVALID_JSON),
        AdapterRequest(PROMPT, FormatError.INVALID_JSON),
    )


@pytest.mark.parametrize("error", list(BackendError))
@pytest.mark.parametrize("during_repair", [False, True])
def test_backend_failure_stops_immediately_with_menu_guidance(error, during_repair):
    outcomes = [MALFORMED, error, VALID] if during_repair else [error, VALID]
    adapter = ScriptedAdapter(outcomes)

    result = run_offline(PROMPT, adapter)

    assert result == Failure(error)
    assert result.guidance == MENU_GUIDANCE
    assert not result.needs_human_review
    expected = (AdapterRequest(PROMPT),)
    if during_repair:
        expected += (AdapterRequest(PROMPT, FormatError.INVALID_JSON),)
    assert adapter.requests == expected

from dataclasses import FrozenInstanceError
from datetime import date

import pytest

from ingest.bronze_classification import classify_bronze_record
from ingest.records import CSVRecord


FILE_ID = "a" * 64
EVENT_ID = "b" * 64
RECORD_NO = 17
VALID_TIME = "2020-01-31 23:59:59 UTC"
OTHER_FIELDS = ["view", "0007", "0042", "", "한글\r\n브랜드", "0012.3400", "00010", "session"]


def make_record(fields):
    return CSVRecord(FILE_ID, RECORD_NO, EVENT_ID, fields)


def assert_quarantine(result, record, reason):
    assert result.record is record
    assert result.event_date is None
    assert result.reason_code == reason
    assert result.dataset == "quarantine_bronze_split"
    assert result.partition == f"source_file_id={FILE_ID}"


@pytest.mark.parametrize(
    "fields",
    [
        [],
        [""],
        ["", *OTHER_FIELDS[:-1]],
        ["", *OTHER_FIELDS, "extra"],
        [VALID_TIME, *OTHER_FIELDS, "extra"],
        ["unparseable", *OTHER_FIELDS[:-1]],
    ],
    ids=["zero", "one-empty", "short-empty", "long-empty", "long-valid", "short-invalid"],
)
def test_column_count_takes_priority(fields):
    record = make_record(fields)

    assert_quarantine(classify_bronze_record(record), record, "column_count_mismatch")


def test_empty_event_time_with_nine_fields_has_missing_reason():
    record = make_record(["", *OTHER_FIELDS])

    assert_quarantine(classify_bronze_record(record), record, "event_time_missing")


@pytest.mark.parametrize(
    "event_time",
    [
        "2019-02-29 12:00:00 UTC",
        "1900-02-29 12:00:00 UTC",
        "2020-02-30 12:00:00 UTC",
        "2020-04-31 12:00:00 UTC",
        "2020-13-01 12:00:00 UTC",
        "2020-01-00 12:00:00 UTC",
        "0000-01-01 12:00:00 UTC",
        "2020-01-31 24:00:00 UTC",
        "2020-01-31 23:60:00 UTC",
        "2020-01-31 23:59:60 UTC",
        "２０２０-01-31 23:59:59 UTC",
        "2020-01-31 23:59:5٩ UTC",
        "2020-1-31 23:59:59 UTC",
        "2020-01-31T23:59:59 UTC",
        "2020-01-31\t23:59:59 UTC",
        "2020-01-31 23:59:59.000 UTC",
        "2020-01-31 23:59:59 +00:00",
        "2020-01-31 23:59:59 UTC+00:00",
        "2020-01-31 23:59:59 utc",
        VALID_TIME + "\n",
        VALID_TIME + "\r\n",
        " " + VALID_TIME,
        VALID_TIME + " ",
        " ",
    ],
)
def test_invalid_event_time_is_unparseable(event_time):
    record = make_record([event_time, *OTHER_FIELDS])

    assert_quarantine(classify_bronze_record(record), record, "event_time_unparseable")


@pytest.mark.parametrize(
    ("event_time", "expected_date"),
    [
        (VALID_TIME, date(2020, 1, 31)),
        ("2020-02-01 00:00:00 UTC", date(2020, 2, 1)),
        ("2020-02-29 12:34:56 UTC", date(2020, 2, 29)),
        ("2000-02-29 12:34:56 UTC", date(2000, 2, 29)),
        ("0001-01-01 00:00:00 UTC", date(1, 1, 1)),
    ],
    ids=["before-utc-midnight", "utc-midnight", "leap-day", "century-leap-day", "year-one"],
)
def test_valid_event_time_uses_utc_date_partition(event_time, expected_date):
    record = make_record([event_time, *OTHER_FIELDS])

    result = classify_bronze_record(record)

    assert result.record is record
    assert type(result.event_date) is date
    assert result.event_date == expected_date
    assert result.reason_code is None
    assert result.dataset == "bronze_real"
    assert result.partition == f"event_date={expected_date.isoformat()}"


def test_same_file_may_route_to_dates_outside_first_records_month():
    january = make_record([VALID_TIME, *OTHER_FIELDS])
    february = make_record(["2020-02-15 10:00:00 UTC", *OTHER_FIELDS])

    results = [classify_bronze_record(record) for record in (january, february)]

    assert [result.dataset for result in results] == ["bronze_real", "bronze_real"]
    assert [result.reason_code for result in results] == [None, None]
    assert [result.partition for result in results] == [
        "event_date=2020-01-31",
        "event_date=2020-02-15",
    ]


@pytest.mark.parametrize(
    ("event_time", "extra_fields"),
    [(VALID_TIME, []), ("", []), (VALID_TIME + "\n", []), (VALID_TIME, ["extra"])],
)
def test_original_fields_and_identifiers_are_preserved(event_time, extra_fields):
    fields = [event_time, *OTHER_FIELDS, *extra_fields]
    before = fields.copy()
    record = make_record(fields)

    result = classify_bronze_record(record)

    assert result.record is record
    assert result.record.fields is fields
    assert result.record.fields == before
    assert result.record.source_file_id == FILE_ID
    assert result.record.source_event_id == EVENT_ID
    assert result.record.source_record_no == RECORD_NO


def test_classification_result_is_frozen():
    result = classify_bronze_record(make_record([VALID_TIME, *OTHER_FIELDS]))

    with pytest.raises(FrozenInstanceError):
        result.partition = "event_date=2020-02-01"

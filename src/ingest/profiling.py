"""단일 원본의 활성 bronze 스냅샷을 읽어 JSON 직렬화 가능한 집계를 만든다."""
from contextlib import contextmanager
from datetime import date
import re

import duckdb

from lake_io import (
    BronzeSnapshot,
    LocalBackend,
    ManifestError,
    PathEscapeError,
    reading_bronze_snapshot,
)
from lake_io.staging_reader import staging_spill_directory, validate_staging_name


_BRONZE = "bronze_real"
_QUARANTINE = "quarantine_bronze_split"
_ORIGINAL = (
    "event_time", "event_type", "product_id", "category_id", "category_code",
    "brand", "price", "user_id", "user_session",
)


@contextmanager
def _workspace(backend, run_id):
    # lake_io가 검사한 별도 run staging에 빈 경로를 준비한다.
    backend.policy.validate_write("staging", _BRONZE)
    root = backend._data_path(backend.data / "_staging" / run_id)
    root.parent.mkdir(parents=True, exist_ok=True)
    data_device = backend.data.stat().st_dev
    if root.parent.stat().st_dev != data_device:
        raise PathEscapeError("프로파일 spill은 data 파일시스템에 있어야 합니다")
    root.mkdir()  # 동일 작업 ID의 겹치는 호출이 서로의 staging을 정리하지 않게 한다.
    try:
        with staging_spill_directory(backend, run_id, "profiling") as spill:
            if spill.stat().st_dev != data_device:
                raise PathEscapeError("프로파일 spill은 data 파일시스템에 있어야 합니다")
            yield spill
    finally:
        root.rmdir()


def _rows(connection, sql, parameters=None):
    result = connection.execute(sql, parameters)
    columns = [column[0] for column in result.description]
    # 호출 쿼리의 결과는 집계 그레인으로만 구성한다.
    return [dict(zip(columns, row, strict=True)) for row in result.fetchall()]


def _mount(connection, snapshot, dataset, view, empty_columns):
    entries = [
        (output, files)
        for output, files in zip(snapshot.run.outputs, snapshot.files, strict=True)
        if output.dataset == dataset
    ]
    paths = [str(path) for _, files in entries for path in files]
    # DuckDB에 넘기기 전에 명시 경로가 glob 패턴으로 해석될 가능성을 차단한다.
    if any(not path.endswith(".parquet") or any(char in path for char in "*?[]") for path in paths):
        raise ManifestError("스냅샷에는 와일드카드 없는 Parquet 경로가 필요합니다")
    if paths:
        connection.read_parquet(paths, hive_partitioning=False, filename=True).create_view(view)
    else:
        columns = ", ".join(f"NULL::{kind} AS {name}" for name, kind in empty_columns)
        connection.execute(f"CREATE TEMP VIEW {view} AS SELECT {columns} WHERE false")
    return entries


def _reconcile(connection, snapshot: BronzeSnapshot, expected_month):
    bronze = _mount(connection, snapshot, _BRONZE, "bronze_events", (
        *((field, "VARCHAR") for field in _ORIGINAL),
        ("event_date", "DATE"), ("source_file_id", "VARCHAR"), ("filename", "VARCHAR"),
    ))
    quarantine = _mount(connection, snapshot, _QUARANTINE, "quarantined", (
        ("source_file_id", "VARCHAR"), ("filename", "VARCHAR"), ("reason_code", "VARCHAR"),
        ("run_id", "VARCHAR"),
    ))
    outside = []
    totals = {}
    for dataset, view, entries in (
        (_BRONZE, "bronze_events", bronze), (_QUARANTINE, "quarantined", quarantine),
    ):
        if dataset == _BRONZE:
            extra = """, min(event_date)::VARCHAR AS first_date,
                max(event_date)::VARCHAR AS last_date, count(event_date) AS dated_rows"""
            identity = "source_file_id IS DISTINCT FROM ?"
            parameters = [snapshot.run.source_file_id]
        else:
            extra = ""
            identity = "source_file_id IS DISTINCT FROM ? OR run_id IS DISTINCT FROM ?"
            parameters = [snapshot.run.source_file_id, snapshot.run.run_id]
        counts = {row["filename"]: row for row in _rows(connection, f"""
            SELECT filename, count(*) AS rows, count(*) FILTER (WHERE {identity}) AS bad_identity
                   {extra}
            FROM {view}
            GROUP BY filename
        """, parameters)}
        totals[dataset] = sum(item["rows"] for item in counts.values())
        for output, files in entries:
            day = output.partition.removeprefix("event_date=")
            locations = []
            for file in files:
                path = str(file)
                item = counts.pop(path, None)
                rows = item["rows"] if item else 0
                if item and item["bad_identity"]:
                    raise ManifestError("Parquet 원본 ID 또는 격리 run ID가 스냅샷과 다릅니다")
                if item and dataset == _BRONZE and (
                    item["first_date"] != day or item["last_date"] != day or item["dated_rows"] != rows
                ):
                    raise ManifestError("Parquet event_date가 스냅샷 파티션과 다릅니다")
                locations.append({"path": path, "rows": rows})
            rows = sum(file["rows"] for file in locations)
            if rows != output.rows:
                raise ManifestError("실제 Parquet 파티션 행 수가 run manifest와 다릅니다")
            if dataset == _BRONZE and day[:7] != expected_month:
                outside.append({
                    "dataset": dataset, "partition": output.partition, "version": output.version,
                    "rows": rows, "files": locations,
                })
        if counts:
            raise ManifestError("스냅샷 파일 목록에 없는 파일이 집계되었습니다")
    run = snapshot.run
    total = sum(totals.values())
    if (totals[_BRONZE], totals[_QUARANTINE], total) != (
        run.bronze_rows, run.quarantine_rows, run.checks.source_records,
    ):
        raise ManifestError("실제 bronze·격리 합계가 run manifest와 다릅니다")
    return {
        "reconciliation": {
            "source_records": total, "bronze_rows": totals[_BRONZE],
            "quarantine_rows": totals[_QUARANTINE],
        },
        "outside_expected_month": {
            "rows": sum(partition["rows"] for partition in outside), "partitions": outside,
        },
        "dates": _rows(connection, """
            SELECT event_date::VARCHAR AS event_date, count(*) AS rows
            FROM bronze_events GROUP BY 1 ORDER BY 1
        """),
        "quarantine_reasons": _rows(connection, """
            SELECT reason_code, count(*) AS rows FROM quarantined GROUP BY 1 ORDER BY 1
        """),
    }


def _distribution(expression, prefix=""):
    # DuckDB 이산 분위수는 실제 관측값을 반환하고 극단값 사이 보간을 피한다.
    return ", ".join(
        f"{aggregate} AS {prefix}{name}"
        for name, aggregate in (
            ("observations", f"count({expression})"),
            ("minimum", f"min({expression})"),
            ("q1", f"quantile_disc({expression}, 0.25)"),
            ("median", f"quantile_disc({expression}, 0.50)"),
            ("q3", f"quantile_disc({expression}, 0.75)"),
            ("maximum", f"max({expression})"),
        )
    )


def _attach_profile_views(connection):
    connection.execute(r"""
        CREATE TEMP MACRO missing_state(value) AS CASE
            WHEN value IS NULL THEN 'null'
            WHEN value = '' THEN 'empty'
            WHEN regexp_full_match(value, '[[:space:]\p{Z}\x{0085}\x{001C}-\x{001F}]+')
                THEN 'whitespace'
            ELSE 'present'
        END
    """)
    connection.execute("""
        CREATE TEMP VIEW observed AS
        SELECT *,
               CASE WHEN regexp_full_match(event_time,
                      '[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} UTC')
                    THEN try_strptime(event_time, '%Y-%m-%d %H:%M:%S UTC')
               END AS event_ts,
               missing_state(user_id) = 'present' AS known_user,
               missing_state(user_session) = 'present' AS known_session,
               missing_state(product_id) = 'present' AS known_product
        FROM bronze_events
    """)


def _event_profile(connection):
    originals = ", ".join(_ORIGINAL)
    missing = {field: dict.fromkeys(("empty", "whitespace", "null", "present"), 0)
               for field in _ORIGINAL}
    for row in _rows(connection, f"""
        SELECT field, missing_state(value) AS state, count(*) AS rows
        FROM bronze_events UNPIVOT INCLUDE NULLS (value FOR field IN ({originals}))
        GROUP BY field, state
    """):
        missing[row["field"]][row["state"]] = row["rows"]

    concentration = {
        field: _rows(connection, f"""
            WITH attr AS (
                SELECT missing_state({field}) AS state,
                       CASE WHEN state = 'present' THEN {field} END AS value
                FROM bronze_events
            )
            SELECT state, value, count(*) AS rows, count(*) / sum(count(*)) OVER () AS share
            FROM attr GROUP BY state, value ORDER BY rows DESC, state, value
        """)
        for field in ("category_id", "category_code", "brand")
    }
    price = _rows(connection, f"""
        SELECT count(*) FILTER (WHERE state = 'present' AND numeric IS NULL) AS unparseable_rows,
               count(*) FILTER (WHERE numeric = 0) AS zero_rows,
               count(*) FILTER (WHERE numeric < 0) AS negative_rows,
               count(*) FILTER (WHERE numeric <= 0) AS nonpositive_rows,
               {_distribution("numeric", "numeric__")}
        FROM (
            SELECT state, CASE WHEN state = 'present' AND isfinite(parsed) THEN parsed END AS numeric
            FROM (
                SELECT missing_state(price) AS state, TRY_CAST(price AS DOUBLE) AS parsed
                FROM bronze_events
            )
        )
    """)[0]
    _nest_distributions(price, ("numeric",))
    return {
        "event_types": _rows(connection, """
            SELECT left(event_date::VARCHAR, 7) AS month, event_type, count(*) AS rows,
                   count(*) / sum(count(*)) OVER (PARTITION BY month) AS share
            FROM bronze_events GROUP BY month, event_type ORDER BY month, event_type
        """),
        "missing": missing,
        "concentration": concentration,
        "duplicates": _rows(connection, f"""
            SELECT count(*) FILTER (WHERE size > 1) AS groups,
                   coalesce(sum(size) FILTER (WHERE size > 1), 0) AS rows,
                   coalesce(sum(size - 1), 0) AS excess_rows,
                   rows / nullif(sum(size), 0) AS row_share,
                   excess_rows / nullif(sum(size), 0) AS excess_row_share
            FROM (SELECT count(*) AS size FROM bronze_events GROUP BY {originals})
        """)[0],
        "price": price,
        "users": {
            "events_without_user_id": sum(missing["user_id"][state] for state in ("empty", "whitespace", "null")),
            "events_per_user": _rows(connection, f"""
                SELECT {_distribution("event_count")}
                FROM (
                    SELECT count(*) AS event_count FROM bronze_events
                    WHERE missing_state(user_id) = 'present' GROUP BY user_id
                )
            """)[0],
        },
    }


def _session_profile(connection):
    connection.execute("""
        CREATE TEMP VIEW session_events AS
        SELECT * FROM observed WHERE known_user AND known_session
    """)
    connection.execute("""
        CREATE TEMP VIEW raw_session_ids AS
        SELECT count(*) AS events, count(DISTINCT user_id) FILTER (WHERE known_user) AS users,
               count(*) FILTER (WHERE NOT known_user) AS rows_without_user
        FROM observed WHERE known_session GROUP BY user_session
    """)
    reuse = _rows(connection, """
        SELECT count(*) AS raw_ids, count(*) FILTER (WHERE users > 1) AS multi_user_ids,
               coalesce(sum(events) FILTER (WHERE users > 1), 0) AS rows_using_multi_user_ids,
               count(*) FILTER (WHERE rows_without_user > 0) AS ids_with_missing_user_rows,
               count(*) FILTER (WHERE users = 0) AS ids_without_known_user
        FROM raw_session_ids
    """)[0]
    reuse["distinct_users_per_raw_id"] = _rows(connection, """
        SELECT users AS distinct_users, count(*) AS raw_ids FROM raw_session_ids
        GROUP BY users ORDER BY users
    """)
    coverage = _rows(connection, """
        SELECT count(*) FILTER (WHERE NOT known_session) AS rows_without_raw_session_id,
               count(*) FILTER (WHERE NOT known_user) AS rows_without_user_id,
               count(*) FILTER (WHERE NOT (known_user AND known_session)) AS rows_without_usable_pair,
               count(*) FILTER (WHERE event_ts::DATE IS DISTINCT FROM event_date) AS bad_utc_time_rows
        FROM observed
    """)[0]
    connection.execute("""
        CREATE TEMP VIEW session_rollup AS
        WITH dated AS (
            SELECT *, lag(event_date) OVER (
                PARTITION BY user_id, user_session ORDER BY event_date
            ) AS prior_date
            FROM session_events
        )
        SELECT user_id, user_session, count(*) AS events,
               CASE WHEN count(*) FILTER (WHERE event_ts::DATE IS DISTINCT FROM event_date) = 0
                    THEN date_diff('second', min(event_ts), max(event_ts)) END AS seconds,
               max(greatest(date_diff('day', prior_date, event_date) - 1, 0)) AS inactive_days,
               count(*) FILTER (WHERE event_type = 'view') AS views,
               count(*) FILTER (WHERE event_type = 'cart') AS carts,
               count(*) FILTER (WHERE event_type = 'remove_from_cart') AS removals,
               count(*) FILTER (WHERE event_type = 'purchase') AS purchases
        FROM dated GROUP BY user_id, user_session
    """)
    distributions = {
        name: _rows(connection, f"SELECT {_distribution(field)} FROM session_rollup")[0]
        for name, field in (
            ("event_count", "events"), ("duration_seconds", "seconds"),
            ("max_inactive_utc_days", "inactive_days"),
        )
    }
    return {
        "basis": "observed (user_id, user_session) pairs",
        "raw_id_reuse": reuse,
        **coverage,
        **distributions,
        "purchases": _purchase_profile(connection),
    }


def _purchase_profile(connection):
    counts = _rows(connection, """
        SELECT count(*) AS all_purchase_rows,
               count(*) FILTER (WHERE NOT (known_user AND known_session)) AS rows_without_usable_session
        FROM observed WHERE event_type = 'purchase'
    """)[0]
    same_session = _rows(connection, """
        SELECT coalesce(sum(purchases), 0) AS eligible_rows,
               coalesce(sum(purchases) FILTER (WHERE carts = 0), 0) AS without_cart_rows,
               coalesce(sum(purchases) FILTER (WHERE views = 0), 0) AS without_view_rows,
               without_cart_rows / nullif(eligible_rows, 0) AS without_cart_share,
               without_view_rows / nullif(eligible_rows, 0) AS without_view_share
        FROM session_rollup
    """)[0]

    prior = _rows(connection, """
        WITH product_timeline AS (
            SELECT event_type, event_ts,
                   min(event_ts) FILTER (WHERE event_type = 'cart') OVER timeline AS first_cart,
                   min(event_ts) FILTER (WHERE event_type = 'view') OVER timeline AS first_view
            FROM session_events
            WHERE known_product AND event_ts::DATE = event_date
            WINDOW timeline AS (PARTITION BY user_id, user_session, product_id)
        )
        SELECT count(*) AS eligible_rows,
               count(*) FILTER (WHERE first_cart IS NULL OR first_cart >= event_ts) AS without_cart_rows,
               count(*) FILTER (WHERE first_view IS NULL OR first_view >= event_ts) AS without_view_rows,
               without_cart_rows / nullif(eligible_rows, 0) AS without_cart_share,
               without_view_rows / nullif(eligible_rows, 0) AS without_view_share
        FROM product_timeline WHERE event_type = 'purchase'
    """)[0]
    prior["excluded_rows_in_usable_sessions"] = same_session["eligible_rows"] - prior["eligible_rows"]

    metrics = (
        "purchase_rows", "known_purchase_products", "known_purchase_instants",
        "purchase_rows_without_product", "purchase_rows_without_valid_time",
        "same_product_extra_rows", "same_product_same_instant_extra_rows",
        "view_rows", "cart_rows", "remove_from_cart_rows",
    )
    selections = ", ".join(_distribution(metric, f"{metric}__") for metric in metrics)
    structure = _rows(connection, f"""
        WITH purchase_details AS (
            SELECT user_id, user_session, count(*) AS purchase_rows,
                   count(DISTINCT product_id) FILTER (WHERE known_product) AS known_purchase_products,
                   count(DISTINCT event_ts) FILTER (WHERE event_ts::DATE = event_date) AS known_purchase_instants,
                   count(*) FILTER (WHERE NOT known_product) AS purchase_rows_without_product,
                   count(*) FILTER (WHERE event_ts::DATE IS DISTINCT FROM event_date) AS purchase_rows_without_valid_time,
                   count(*) FILTER (WHERE known_product) - known_purchase_products AS same_product_extra_rows,
                   count(*) FILTER (WHERE known_product AND event_ts::DATE = event_date)
                     - count(DISTINCT (product_id, event_ts))
                         FILTER (WHERE known_product AND event_ts::DATE = event_date)
                     AS same_product_same_instant_extra_rows
            FROM session_events WHERE event_type = 'purchase'
            GROUP BY user_id, user_session HAVING count(*) > 1
        ),
        multi_purchase AS (
            SELECT details.*, rollup.views AS view_rows, rollup.carts AS cart_rows,
                   rollup.removals AS remove_from_cart_rows
            FROM purchase_details AS details JOIN session_rollup AS rollup USING (user_id, user_session)
        )
        SELECT {selections} FROM multi_purchase
    """)[0]
    multi = _nest_distributions(structure, metrics)
    return {
        **counts, "same_session": same_session, "prior_same_product": prior,
        "multi_purchase_sessions": multi,
    }


def _product_profile(connection):
    result = _rows(connection, """
        SELECT count(*) FILTER (WHERE NOT known_product) AS rows_without_product_id,
               count(*) FILTER (WHERE known_product AND event_ts::DATE IS DISTINCT FROM event_date)
                  AS known_product_rows_without_valid_time
        FROM observed
    """)[0]
    metrics = (
        "distinct_values", "missing_rows", "conflicting_instants", "mixed_missing_present_instants",
        "observed_value_changes", "missing_to_present", "present_to_missing",
        "ambiguous_adjacent_pairs",
    )
    selections = ", ".join(_distribution(metric, f"{metric}__") for metric in metrics)
    for attribute in ("brand", "category_id"):
        aggregates = _rows(connection, f"""
            WITH attribute_rows AS (
                SELECT product_id,
                       CASE WHEN event_ts::DATE = event_date THEN event_ts END AS ts,
                       CASE WHEN missing_state({attribute}) = 'present' THEN {attribute} END AS value
                FROM observed WHERE known_product
            ),
            products AS (
                SELECT product_id, count(DISTINCT value) AS distinct_values,
                       count(*) FILTER (WHERE value IS NULL) AS missing_rows
                FROM attribute_rows GROUP BY product_id
            ),
            instants AS (
                SELECT product_id, ts, count(DISTINCT value) AS present_values, min(value) AS value,
                       bool_or(value IS NULL) AS has_missing
                FROM attribute_rows WHERE ts IS NOT NULL GROUP BY product_id, ts
            ),
            classified AS (
                SELECT *, CASE WHEN present_values = 0 THEN 'missing'
                               WHEN present_values = 1 AND NOT has_missing THEN 'present'
                               ELSE 'ambiguous' END AS state
                FROM instants
            ),
            timeline AS (
                SELECT *, lag(state) OVER chronological AS prior_state,
                          lag(value) OVER chronological AS prior_value
                FROM classified WINDOW chronological AS (PARTITION BY product_id ORDER BY ts)
            ),
            changes AS (
                SELECT product_id,
                       count(*) FILTER (WHERE present_values > 1) AS conflicting_instants,
                       count(*) FILTER (WHERE present_values > 0 AND has_missing)
                           AS mixed_missing_present_instants,
                       count(*) FILTER (WHERE prior_state = 'present' AND state = 'present'
                                          AND prior_value <> value) AS observed_value_changes,
                       count(*) FILTER (WHERE prior_state = 'missing' AND state = 'present')
                           AS missing_to_present,
                       count(*) FILTER (WHERE prior_state = 'present' AND state = 'missing')
                           AS present_to_missing,
                       count(*) FILTER (WHERE prior_state IS NOT NULL AND
                                          (prior_state = 'ambiguous' OR state = 'ambiguous'))
                           AS ambiguous_adjacent_pairs
                FROM timeline GROUP BY product_id
            ),
            per_product AS (
                SELECT distinct_values, missing_rows,
                       coalesce(conflicting_instants, 0) AS conflicting_instants,
                       coalesce(mixed_missing_present_instants, 0) AS mixed_missing_present_instants,
                       coalesce(observed_value_changes, 0) AS observed_value_changes,
                       coalesce(missing_to_present, 0) AS missing_to_present,
                       coalesce(present_to_missing, 0) AS present_to_missing,
                       coalesce(ambiguous_adjacent_pairs, 0) AS ambiguous_adjacent_pairs
                FROM products LEFT JOIN changes USING (product_id)
            )
            SELECT count(*) AS products,
                   count(*) FILTER (WHERE distinct_values > 1) AS products_with_variation,
                   count(*) FILTER (WHERE missing_rows > 0) AS products_with_missing,
                   count(*) FILTER (WHERE conflicting_instants > 0) AS products_with_conflict,
                   count(*) FILTER (WHERE mixed_missing_present_instants > 0) AS products_with_mixed_instants,
                   {selections}
            FROM per_product
        """)[0]
        result[attribute] = _nest_distributions(aggregates, metrics)
    return result


def _nest_distributions(row, metrics):
    # 집계의 고정 별칭을 보고서의 분포 객체로 되돌린다.
    for metric in metrics:
        prefix = f"{metric}__"
        row[metric] = {key.removeprefix(prefix): row.pop(key) for key in tuple(row)
                       if key.startswith(prefix)}
    return row


def profile_bronze_snapshot(
    backend: LocalBackend,
    source_file_id: str,
    *,
    expected_month: str,
    workspace_run_id: str,
    memory_limit_bytes: int,
    max_spill_bytes: int,
) -> dict:
    """호출자 지정 월·작업 ID·자원 한도로 고정된 활성 게시본을 집계한다."""
    if type(expected_month) is not str or not re.fullmatch(r"[0-9]{4}-[0-9]{2}", expected_month):
        raise ValueError("expected_month는 YYYY-MM이어야 합니다")
    date.fromisoformat(f"{expected_month}-01")
    validate_staging_name(workspace_run_id)
    if type(memory_limit_bytes) is not int or memory_limit_bytes < 1:
        raise ValueError("memory_limit_bytes는 양의 정수여야 합니다")
    if type(max_spill_bytes) is not int or max_spill_bytes < 0:
        raise ValueError("max_spill_bytes는 음이 아닌 정수여야 합니다")

    with reading_bronze_snapshot(backend, workspace_run_id, source_file_id) as snapshot:
        if workspace_run_id == snapshot.run.run_id:
            raise ValueError("프로파일 작업 ID는 활성 bronze run ID와 달라야 합니다")
        with _workspace(backend, workspace_run_id) as spill, duckdb.connect(":memory:", config={
            "memory_limit": f"{memory_limit_bytes}B",
            "max_temp_directory_size": f"{max_spill_bytes}B",
            "temp_directory": str(spill),
            "threads": "1",
            "autoload_known_extensions": "false",
            "autoinstall_known_extensions": "false",
        }) as connection:
            base = _reconcile(connection, snapshot, expected_month)
            _attach_profile_views(connection)
            return {
                "source_file_id": source_file_id,
                "snapshot_run_id": snapshot.run.run_id,
                "expected_month": expected_month,
                "workspace_run_id": workspace_run_id,
                "limits": {"memory_limit_bytes": memory_limit_bytes, "max_spill_bytes": max_spill_bytes},
                **base,
                **_event_profile(connection),
                "sessions": _session_profile(connection),
                "product_attributes": _product_profile(connection),
            }

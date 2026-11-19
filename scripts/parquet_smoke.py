"""작은 합성 fixture로 PyArrow와 DuckDB의 Parquet 호환성을 검증한다."""

import argparse
import os
import platform
from datetime import date
from hashlib import sha256
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


def new_output_dir(value: str) -> Path:
    tmpdir = os.environ.get("TMPDIR")
    if not tmpdir:
        raise ValueError("TMPDIR을 지정해야 합니다")

    repository = Path(__file__).resolve().parents[1]
    scratch = Path(os.path.abspath(tmpdir))
    output = Path(os.path.abspath(value))
    if (
        output == scratch
        or not output.is_relative_to(scratch)
        or output.is_relative_to(repository)
    ):
        raise ValueError("출력은 저장소 밖 TMPDIR 아래의 새 디렉터리여야 합니다")
    # DuckDB가 절대 경로의 문자를 파일 패턴으로 해석하지 않게 한다.
    if any(character in str(output) for character in "*?["):
        raise ValueError("출력 경로에 파일 패턴 문자를 사용할 수 없습니다")

    # 심볼릭 링크 부모를 따라가지 않고, 기존 출력은 mkdir에서 거부한다.
    for parent in reversed(output.parents):
        if parent.is_symlink():
            raise ValueError(f"출력 경로의 심볼릭 링크 부모는 허용하지 않습니다: {parent}")
    output.mkdir()
    return output


def verify_parquet(output: Path) -> None:
    # 원본 파일 대신 고정 합성 문자열을 사용하며 가격 모양 값도 문자열로 유지한다.
    source_file_id = sha256(b"synthetic-parquet-smoke-source").hexdigest()
    fixtures = [
        (date(2020, 1, 1), ["한글 café 🐍", "00042", "", "첫 줄\n둘째 줄", "0012.3400"]),
        (date(2020, 1, 1), ["東京", "00000", "", "a\r\nb", "0.00"]),
        (date(2020, 1, 2), ["Ångström", "007", "", "line\nend", "99.9900"]),
    ]
    rows = [
        {
            "source_record_no": record_no,
            "source_event_id": sha256(f"{source_file_id}:{record_no}".encode("utf-8")).hexdigest(),
            "event_date": event_date,
            "raw_fields": fields,
        }
        for record_no, (event_date, fields) in enumerate(fixtures, start=1)
    ]
    schema = pa.schema([
        pa.field("source_record_no", pa.int64(), nullable=False),
        pa.field("source_event_id", pa.string(), nullable=False),
        pa.field("event_date", pa.date32(), nullable=False),
        pa.field("raw_fields", pa.list_(pa.field("element", pa.string(), nullable=False)), nullable=False),
    ])
    selected = [output / "part-0.parquet", output / "part-1.parquet"]
    extra = output / "unlisted.parquet"

    # 목록 밖에도 유효한 파일을 두고 DuckDB가 명시한 두 파일만 집계하는지 검산한다.
    for file, expected_rows in zip([*selected, extra], [rows[:2], rows[2:], rows[:1]], strict=True):
        expected_table = pa.Table.from_pylist(expected_rows, schema=schema)
        with file.open("xb") as sink:
            pq.write_table(expected_table, sink, compression="NONE")
        with pq.ParquetFile(file) as parquet:
            actual = parquet.read()
        assert actual.schema.equals(schema), (file.name, actual.schema)
        assert actual.to_pylist() == expected_rows, file.name
        print(f"{file.name}: {file.stat().st_size} bytes")

    print(f"PyArrow schema:\n{schema}")
    print("ASSERT OK: PyArrow 문자열·원본 필드 목록·레코드 번호·ID·날짜 왕복")

    paths = [str(path) for path in selected]
    with duckdb.connect(database=":memory:") as connection:
        counts = connection.execute(
            """
            SELECT count(*), count(DISTINCT source_event_id)
            FROM read_parquet(?, hive_partitioning = false)
            """,
            [paths],
        ).fetchone()
        daily = connection.execute(
            """
            SELECT event_date, count(*)
            FROM read_parquet(?, hive_partitioning = false)
            GROUP BY event_date
            ORDER BY event_date
            """,
            [paths],
        ).fetchall()
    assert counts == (3, 3), counts
    assert daily == [(date(2020, 1, 1), 2), (date(2020, 1, 2), 1)], daily
    print(
        f"ASSERT OK: DuckDB 명시 파일 {[path.name for path in selected]}, "
        f"행={counts[0]}, 고유 ID={counts[1]}"
    )
    print(
        "ASSERT OK: DuckDB 날짜별 행 "
        + ", ".join(f"{day.isoformat()}={count}" for day, count in daily)
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_dir", help="TMPDIR 아래에 새로 만들 출력 디렉터리")
    args = parser.parse_args()
    if not __debug__:
        parser.error("assert 검증이 활성화된 Python이 필요합니다")
    try:
        output = new_output_dir(args.output_dir)
    except FileExistsError:
        parser.error("출력 디렉터리가 이미 존재합니다")
    except (OSError, ValueError) as error:
        parser.error(str(error))

    print("합성 Parquet fixture smoke")
    print(f"Python {platform.python_version()} | PyArrow {pa.__version__} | DuckDB {duckdb.__version__}")
    verify_parquet(output)


if __name__ == "__main__":
    main()

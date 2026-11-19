# 1단계 PyArrow·DuckDB Parquet 호환성 smoke

## 범위와 실행 환경

기획서 6.1의 논리 레코드 번호와 식별자, 6.3의 Parquet 및 원본 값 보존을 합성 fixture로 확인했다. `pyproject.toml`과 `uv.lock`에는 PyArrow와 DuckDB가 없었다. 두 패키지만 TMPDIR 아래의 uv 격리 환경에 설치했으며 프로젝트 환경과 의존성 파일은 그대로다.

저장소 루트에서 아래 명령으로 실행했다. uv 캐시와 출력은 같은 scratch 디렉터리에 두었다.

```sh
scratch=$(mktemp -d "${TMPDIR:?}/parquet-smoke.XXXXXX")
script="$PWD/scripts/parquet_smoke.py"
cd "$scratch"
UV_CACHE_DIR="$scratch/uv-cache" UV_NO_ENV_FILE=1 UV_PYTHON_DOWNLOADS=never \
  PYTHONDONTWRITEBYTECODE=1 uv run --no-project --python 3.13 \
  --with pyarrow --with duckdb python "$script" "$scratch/output"
```

## 실제 출력

종료 코드는 0이었다. 파일 크기, 행 수와 날짜는 이번 합성 fixture의 결과다.

```text
합성 Parquet fixture smoke
Python 3.13.18 | PyArrow 26.0.1 | DuckDB 2.0.0
part-0.parquet: 1889 bytes
part-1.parquet: 1734 bytes
unlisted.parquet: 1771 bytes
PyArrow schema:
source_record_no: int64 not null
source_event_id: string not null
event_date: date32[day] not null
raw_fields: list<element: string not null> not null
  child 0, element: string not null
ASSERT OK: PyArrow 문자열·원본 필드 목록·레코드 번호·ID·날짜 왕복
ASSERT OK: DuckDB 명시 파일 ['part-0.parquet', 'part-1.parquet'], 행=3, 고유 ID=3
ASSERT OK: DuckDB 날짜별 행 2020-01-01=2, 2020-01-02=1
```

PyArrow는 Unicode, 앞자리 0, 빈 문자열, LF와 CRLF, 가격 모양 문자열과 필드 순서를 포함한 행 전체를 같은 스키마로 왕복했다. 가격 모양 값은 단위가 정해지지 않은 문자열로 유지했다. DuckDB는 선택 목록에 있는 두 파일로만 검산했다. `unlisted.parquet`는 목록 밖 파일이 합산되지 않았음을 확인하기 위해 둔 합성 파일이다.

출력 인자 생략, 기존 출력 디렉터리, 저장소의 lake 경로, 임시 디렉터리 내 심볼릭 링크 부모, 파일 패턴 문자가 포함된 경로를 각각 시험했다. 다섯 입력은 모두 종료 코드 2로 거부됐고 생성한 세 파일의 SHA-256은 같았다. lake 경로는 문자열 검사에서 거부됐다.

## Veri 최종 확인

소형 합성 fixture Parquet smoke는 Veri 1차 검토에서 명시적 통과했다. 별도 scratch와 uv 격리 환경에서 Python 3.13.18, PyArrow 26.0.1, DuckDB 2.0.0을 명시해 실행하고 종료 코드 0을 독립 확인했다. PyArrow의 스키마·행 전체 왕복과 DuckDB의 명시 파일 선택·3행/고유 ID 3개·날짜별 2행/1행 집계가 통과했다. DuckDB의 모든 필드 값·타입 왕복까지 대조한 것은 아니다.

출력 인자 생략, 기존 디렉터리, 저장소 내부 경로, 심볼릭 링크 부모, glob 문자 경로, assert가 비활성화되는 Python -O의 6개 음성 경우도 독립 실행해 모두 종료 코드 2로 거부됨을 확인했다. 음성 검증 전후 합성 Parquet 파일 해시는 동일했다. 설명 주석·docstring은 한글이며 Unicode 검증용 외국어 fixture는 설명 주석과 구분했다.

검증 출력과 패키지 환경은 scratch에만 두고 원본이나 프로젝트 의존성·가상환경을 변경하지 않았다. 최종 bronze 스키마·실제 Parquet 파이프라인 의존성 도입·실데이터 성능·분할 및 게시 게이트·1단계 전체 통과는 이번 승인 범위 밖이다.

## 검증 경계

이번 결과는 두 라이브러리의 소형 fixture 호환성에 한정된다. 최종 bronze 스키마, 분할기와 대용량 스트리밍, 실데이터 호환성, 게시 게이트는 검증 범위 밖이다.

## 부모 세션 독립 재실행

데브가 스크립트와 보고서를 모두 읽고 새 scratch 출력 경로에서 `--with pyarrow==26.0.1 --with duckdb==2.0.0`으로 버전을 명시해 다시 실행했다. Python 3.13.18에서 종료 코드 0, 위와 동일한 파일 크기·스키마·문자열 및 목록 왕복·명시 파일 SQL 집계 단언 통과를 확인했다. 원본 데이터와 프로젝트 의존성 파일은 변경하지 않았다. 위 다섯 음성 입력의 실행 기록은 Paseo 세션 결과이며 부모 세션에서는 별도로 재실행하지 않았다.

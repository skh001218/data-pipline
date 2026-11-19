# 1단계 중간 Parquet staging writer 보고서

## 완료 범위

`stage_records(backend, run_id, source_file_id, records, *, batch_rows, max_output_bytes, min_free_bytes)`를 구현했다. `backend.staging_dir("bronze_real", f"source_file_id={source_file_id}", run_id)`가 반환한 임시 작업 경로에만 기록한다. 이 원본 파일 ID 파티션은 중간 작업용이며 게시 대상에서 제외한다.

레코드는 순차 소비하고 한 배치의 행만 버퍼링한다. 배치가 찰 때와 마지막 잔여 배치에 Parquet 파일을 하나씩 만들고, 결과는 이번 호출에서 쓴 `row_count`와 `file_count`를 담는다. 빈 입력은 `0 / 0`을 반환한다. 파일 ID 형식과 이벤트 ID 계산에는 기존 식별자 함수를 사용하며, 레코드마다 파일 ID 일치, 1부터 연속된 내장 정수 번호, 이벤트 ID 일치, 원본 필드의 문자열 목록 여부를 검사한다. 필드 목록의 너비와 각 문자열은 그대로 유지한다.

중간 스키마는 `source_file_id: string`, `source_record_no: int64`, `source_event_id: string`, `raw_fields: list<string>`이다. 네 필드와 목록 원소에는 null을 허용하지 않는다. 빈 문자열과 빈 목록은 그대로 저장한다.

배치 및 예산 인자는 호출자가 모두 지정한다. 초기 읽기 전, 각 파일 쓰기 직전·직후, 반환 직전에 `measure_staging`과 `check_output_budget`으로 실제 파일 크기 합계와 해당 파일시스템의 가용 공간을 확인한다. 기존 파일도 측정에 포함한다. 각 파일을 `xb`로 열어 동일 파일명의 덮어쓰기를 거부하고, 검증·쓰기·iterator 실패는 전파하면서 staging을 보존한다.

## 실제 테스트 결과

기존 프로젝트 환경에서 PyArrow 26.0.1과 DuckDB 2.0.0을 확인했다. 의존성 동기화, 네트워크, 다운로드를 끄고 `uv run pytest tests/test_intermediate_parquet.py -q`를 실행했다.

- 구현 전 임시 함수에서 `33 failed in 0.31s`를 확인했다. 종료 코드는 1이었다.
- 구현 후 테스트 fixture에 `DatasetPolicy("real")`을 명시하고 정책 적용 상태에서 같은 시험을 실행했다. 실제 출력은 아래와 같으며 종료 코드는 0이었다.

```text
.................................                                        [100%]
33 passed in 0.40s
```

임시 파일에서 5행을 2·2·1행의 세 조각으로 다시 읽어 스키마, 행 합계, 원본 문자열과 CRLF, 빈 문자열·목록, 번호·ID, 동일 내용에 대한 별도 ID를 검증했다. 잘못된 입력, 기존 파일 보존, 중간 iterator 오류, 실제 출력량 초과와 가용 디스크 부족을 확인했다. 모든 시험에서 `backend.publish` 호출은 0회였다.

## Veri 최종 확인 — 1차 통과

중간 Parquet staging writer와 고정 의존성 5파일은 Veri 1차 검토에서 명시적 통과했다. 표적 시험 33개를 독립 실행해 모두 통과했으며 Python 3.13.18, PyArrow 26.0.1, DuckDB 2.0.0의 실제 import 버전과 `uv lock --check --offline` 성공(12개 패키지)을 확인했다. 설명 주석·docstring은 한글이며 코드와 일치한다.

별도 쓰기 실패 주입에서 원래 예외 전파·진단용 부분 파일 보존·게시 manifest 미생성을 확인했다. 과거 TDD 및 작성자 전체 시험 기록은 이번에 독립 재현하지 않았다. 아래 최종 분할·전체 입력 검증·예산 집계·활성화·게시 게이트의 미검증 범위는 유지하며, 1단계 전체 통과를 의미하지 않는다.

## 미검증 범위

가용 공간 측정은 순간값이다. 쓰기 중 공간을 예약하거나 파일 생성을 바이트 단위로 중단시키는 검사는 없으므로, 사후 검사에서 초과가 발견되거나 쓰기가 도중에 실패하면 진단용 파일이 staging에 남을 수 있다.

호출자는 압축·raw context가 정상 종료한 뒤 별도 입력 전체 검증을 통과시켜야 다음 단계에 이 파일을 넘길 수 있다. 최종 bronze 날짜·격리 분할과 최종 스키마, 전체 run 출력량 집계, run 메타데이터·활성화, 게시 및 DuckDB 전역 ID 게이트는 이번 시험 범위 밖이다.

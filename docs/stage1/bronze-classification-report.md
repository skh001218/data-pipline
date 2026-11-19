# 1단계 bronze 레코드 분할 판정 보고서

## 사전 상태

승인 기준인 기획서 v12(`eb81a3c`)의 6.1a와 현재 `CSVRecord` 정의를 대조했다. 두 파일은 승인 기준 커밋과 차이가 없었다. 작업 시작 시 이 판정기, 표적 시험과 보고서 경로에는 파일이 없었다.

## 구현 범위

`classify_bronze_record(record: CSVRecord)`는 원본 레코드 참조, UTC 날짜 또는 격리 사유, 데이터셋과 파티션을 불변 `BronzeClassification` 결과로 반환한다. 기존 `CSVRecord` 객체와 필드 목록을 그대로 참조하며 원본 문자열, 레코드 번호, 파일 ID와 이벤트 ID를 바꾸지 않는다.

| 우선순위 | 조건 | 판정 |
| --- | --- | --- |
| 1 | 필드 수가 9개와 다름 | `column_count_mismatch` |
| 2 | 필드가 9개이며 첫 필드가 빈 문자열 | `event_time_missing` |
| 3 | 첫 필드가 정확한 ASCII `YYYY-MM-DD HH:MM:SS UTC` 형식에서 벗어나거나 실제 달력·시각이 아님 | `event_time_unparseable` |
| 4 | 실제 UTC 시각이 확인됨 | `bronze_real/event_date=YYYY-MM-DD` |

격리 대상은 `quarantine_bronze_split/source_file_id=<filehash>`로 간다. 관측 월 입력 없이 실제 UTC 날짜를 쓰므로 같은 원본 파일의 월 경계 밖 날짜도 그 날짜의 bronze 파티션으로 간다.

## 실제 테스트 결과

기존 가상환경에서 의존성 동기화, 네트워크, 다운로드를 끄고 `uv run pytest tests/test_bronze_classification.py -q`를 실행했다.

- 구현 전 `NotImplementedError`를 내는 임시 함수로 각 시험의 실패를 확인했다. 실제 출력은 `42 failed in 0.14s`였고 종료 코드는 1이었다.
- 구현 후 같은 명령의 실제 출력이며, 종료 코드는 0이었다.

```text
..........................................                               [100%]
42 passed in 0.04s
```

너비와 빈 시각의 우선순위, 존재하지 않는 날짜와 시각, 윤년과 세기 예외, UTC 자정 및 월 경계, 비ASCII 숫자, 앞뒤 공백과 종료 개행, 오프셋과 소수초, 원본 문자열 및 식별자 보존, 결과 불변성을 시험했다.

## Veri 최종 확인

v12 기준 레코드별 bronze 날짜·격리 판정 한 기능은 Veri 1차 검토에서 명시적 통과했다. 표적 시험 42개를 독립 실행해 모두 통과했으며, 설명 주석·docstring의 한글 작성과 코드 일치를 확인했다. 원본 레코드 참조를 보존하는 frozen 결과이며 원본 CSVRecord와 필드 목록의 깊은 불변성을 보장하는 것은 아니다. 과거 TDD와 작성자 전체 시험 기록은 이번에 독립 재현하지 않았다.

입력 전체 실패 판정, 최종 격리 필드 작성, Parquet 분할, 전체 run 검증, v12 활성 스냅샷·게시 게이트 및 1단계 전체 통과는 이번 승인 범위 밖이다.

## 후속 범위

격리 Parquet의 `run_id`, `field_count`, `detected_stage`는 writer 통합에서 붙인다. 입력 전체의 CRC·CSV 구조·헤더 검사, 실제 분할 및 격리 출력, 전체 run 검증, 게시 게이트는 이번 순수 함수 시험 범위 밖이다.

# 1단계 세부 계약 및 진행 상태

기준: `docs/plan.md` v8의 6.1·6.3·7.1·8.5·13장과 Alf의 세부 규칙 확정.

## 이벤트 ID (구현: `src/ingest/identity.py`)

- `source_file_id`: **원본 압축 파일 바이트**의 SHA-256, 소문자 hex 64자 전체.
- `source_record_no`: 헤더 제외 논리 CSV 레코드 번호. 1부터 시작하는 정수. 따옴표 안 줄바꿈은 새 레코드가 아니다.
- 직렬화: `f"{source_file_id}:{source_record_no}"`를 UTF-8 인코딩.
- `source_event_id`: 직렬화 바이트의 SHA-256 소문자 hex 64자 전체. 잘라 쓰지 않는다.
- 함수는 형식에 맞지 않는 입력을 자동 보정하지 않고 ValueError로 거부한다.
- 고정 기대값은 `tests/test_source_identity.py`에 상수로 보존한다. 전체 수집·논리 레코드 부여는 아직 구현하지 않았다.

## bronze 분할 계약 (아직 미구현)

- CSV 구조 파손으로 논리 레코드 경계를 확정할 수 없으면 입력 파일 전체 처리를 실패시키고 아무것도 게시하지 않는다.
- 경계는 확정되지만 날짜에 넣을 수 없는 행의 사유:
  - `event_time_missing`: 시각 결측
  - `event_time_unparseable`: 시각 파싱 실패
  - `column_count_mismatch`: 열 개수 불일치
- 격리에는 source_file_id, source_record_no, source_event_id, 원본 필드 문자열 목록, reason_code, detected_stage='bronze_split'를 보존한다.
- 판정 가능한 월 범위 밖 시각은 UTC 날짜의 bronze에 보존하고 프로파일에서 보고한다. silver에서 할 관측 기간 검사를 앞당기지 않는다.
- 원본 논리 레코드 수 = bronze + bronze 격리. 두 출력 합집합에서 ID 고유성과 누락 없음이 필수다.
- 원본 및 가공 데이터 접근·게시에는 lake_io를 사용한다.

## 구현 전 해결할 차단 사항

1. LocalBackend의 dataset 인자는 '/'를 금지한다. 기획 논리 경로 bronze/real 및 quarantine/bronze_split의 안전한 매핑 또는 API 확장 방식을 Alf와 확정해야 한다. 임의 변경하지 않는다.
2. 다운로드 방식·출처·이용 조건 확인 전에는 실데이터 다운로드를 하지 않는다. fixture 기반 작업만 허용됐다.
3. Git 담당에 관한 Alf의 정정은 사용자 직접 지시 및 데브의 상위 운영 규칙과 충돌한다. 사용자 직접 변경 지시 전에는 데브가 커밋·푸시하지 않는다.

## 검증 상태

- 이벤트 ID 고정값 시험: 구현 전 실패 확인 후 구현하여 통과 확인.
- 입력 계약 음성 시험: 구현 전 10건 실패 확인 후 입력 검사를 추가.
- Veri 검토 전 상태이며, 1단계 전체 완료나 게이트 통과를 의미하지 않는다.

# 1단계 raw → 중간 Parquet 통합 수용 시험

## 변경 파일

- `tests/test_raw_intermediate_integration.py`
- `docs/stage1/raw-intermediate-integration-report.md`

## v12 수용 범위

기획서 v12 6.1·6.1a를 기준으로 임시 ZIP·gzip을 직접 생성해 `ingest_raw` → `open_raw_container` → 압축 reader → `closing(iter_csv_records(...))` → `stage_records`를 연결했다. 파일 ID는 실제 저장한 압축 바이트의 SHA-256이다. 압축·raw context가 모두 정상 종료한 뒤에만 시험용 수용 콜백이 호출된다.

- 일반 ZIP, gzip, 작은 로컬 ZIP64 멤버에서 5행을 2·2·1행으로 기록했다. 실제 Parquet 바이트를 읽어 중간 4열의 스키마와 행 전체를 검증했다. 따옴표 안 CRLF, Unicode, 앞자리 0, 빈 필드, 열 수가 2개와 10개인 행의 원문이 모두 보존됐다. 독립 `hashlib` 계산으로 논리 번호와 이벤트 ID를 검산했고 내용이 같은 두 행도 서로 다른 ID로 남았다.
- ZIP 중앙 디렉터리 CRC, gzip 트레일러 CRC와 ISIZE를 각각 손상시켰다. 손상 후 바이트로 해시를 계산했으므로 raw 해시 확인을 지나 실제 압축 오류가 발생했다. 오류가 나기 전 만들어진 Parquet 조각은 staging에 남았고 수용 콜백은 호출되지 않았다.
- 헤더 불일치, 닫히지 않은 따옴표, raw 진입 시 잘못된 기대 해시를 각각 검증했다. 별도 시험에서는 모든 조각이 쓰이고 압축 context가 정상 종료한 다음 임시 raw를 변경해 raw 종료 해시 검사에서 거부되는 것을 확인했다.
- 출력 한도 시험은 실제 첫 Parquet 조각의 바이트로 초과를 검출했다. 가용 디스크 부족은 `disk_usage`를 제어해 첫 조각을 쓰기 전에 검출했다.

기존 `silver_events` 포인터와 파일은 시험 준비에서 `backend.publish`로 만들었다. 이후 모든 사례에서 monkeypatch로 게시 호출 0회, 포인터 바이트와 이전 버전·파일의 보존, 원본 파일 ID별 중간 파티션의 미게시를 확인했다. `HeldLock`은 단일 작성자 시험용이며, 수용 harness는 실제 PostgreSQL `PartitionLock` 또는 활성화 API를 호출하지 않는다.

## 실제 실행 결과

기존 환경에서 의존성 동기화와 네트워크·다운로드를 끄고 `uv run pytest tests/test_raw_intermediate_integration.py -q`를 실행했다. 첫 실행부터 기존 구현으로 통과했고 종료 코드는 0이었다.

```text
..................                                                       [100%]
18 passed in 0.54s
```

별도 TMPDIR 사본에서 기준 18개가 통과한 뒤 아래 보호 동작을 차례로 제거했다. 예상 실패 사유까지 확인했으며 변경은 scratch 사본에만 적용했다.

| 제거하거나 바꾼 동작 | 실제 결과 |
| --- | --- |
| raw 진입·종료 SHA-256 검사 | 4개 실패 |
| CSV 헤더 검사·엄격한 따옴표 처리 | 4개 실패 |
| gzip 끝 오류 전파 | 2개 실패 |
| ZIP CRC 검사 | 1개 실패, 비교용 gzip 2개 통과 |
| 출력량·가용 디스크 예산 검사 | 4개 실패 |
| CRLF를 LF로 바꿔서 기록 | 3개 실패 |

## 미검증 범위

이번 수용 범위는 합성 원본부터 중간 Parquet까지다. 최종 날짜·격리 writer, 월 전체 처리와 실데이터, DuckDB 전역 ID 검증, run manifest·활성 포인터와 전체 bronze 스냅샷 게이트는 범위 밖이다.

## Veri 독립 검토 — 1차 통과

검토 기준 HEAD는 `8ce1ffbba702644b422022e6ea889f1641d5a497`이며, 승인 범위는 위 시험·보고서 두 파일이다. 시험 코드와 보고서를 대조했고 범위 내 차단 지적은 없다. 합성 ZIP·gzip·작은 ZIP64의 실제 Parquet 왕복, 원본 문자열·논리 번호·ID 보존, 압축·CSV·raw 무결성 오류 및 예산 초과 시 성공 콜백 차단과 기존 게시본 보존을 확인했다.

Veri가 기존 가상환경에서 pytest 캐시·바이트코드 생성을 끄고 profile scratch를 사용해 직접 실행한 결과는 `18 passed in 0.55s`, skip 없음이었다. 위 보호 규칙 제거 실험은 개발 측 이력이며 Veri가 이번 검토에서 재실행한 결과가 아니다.

승인은 시험용 연결 harness에 한정한다. 실제 실행 진입점, PostgreSQL 잠금, 최종 출력·게시·활성화·후보 보호, 실제 원본 처리와 1단계 전체 완료를 승인한 것은 아니다.

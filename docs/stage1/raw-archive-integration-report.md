# 1단계 raw·압축·CSV 통합 회귀 시험

## 검증 범위

임시 lake에 작은 합성 ZIP과 gzip 컨테이너를 `LocalBackend.ingest_raw`로 저장했다. 저장된 압축 바이트가 입력과 같은지 확인하고, 그 압축 컨테이너의 SHA-256을 `open_raw_container`와 CSV 레코드의 파일 ID에 사용했다. 압축 해제한 CSV는 바이너리 스트림에서 소비했다.

테스트용 harness는 raw context 안에서 ZIP 또는 gzip context를 열고, 그 안에서 `closing(iter_csv_records(...))`으로 레코드를 끝까지 소비한다. 압축 context와 raw context가 순서대로 정상 종료한 뒤에만 `HeldLock`을 사용하는 게시 함수를 호출한다. 게시 파일은 상태 전이를 확인하기 위한 `fixture.txt`다.

| 사례 | ZIP과 gzip에서 확인한 결과 |
| --- | --- |
| 정상 입력 | 전체 필드 값과 순서, 따옴표 안 CRLF, 논리 번호, 압축 파일 ID, 이벤트 ID가 기대값과 일치했다. 같은 내용의 두 행은 모두 남고 각자 다른 ID를 받았다. context 종료 후 후보의 `fixture.txt`가 게시됐다. |
| 끝 CRC 손상 | ZIP은 중앙 디렉터리의 CRC, gzip은 트레일러의 CRC만 손상시켰다. 손상된 컨테이너 자체의 SHA-256으로 raw 검사를 통과한 뒤 압축 reader가 CRC 오류를 냈다. |
| 닫히지 않은 quote·헤더 불일치 | 정상 압축 컨테이너 안에서 각각 CSV 파싱 오류와 헤더 검증 오류가 발생했다. |
| raw context 종료 전 변경 | 모든 레코드를 읽고 압축 context가 정상 종료한 후, 열린 raw context 내에서 임시 raw 파일의 첫 바이트를 변경했다. raw 종료 시 SHA-256 검사가 실패했다. |

모든 실패 사례에서 게시 함수 호출이 없고, 이전 파티션 포인터의 바이트와 버전이 동일하며, 후보 staging의 `fixture.txt`가 그대로 남고 새 버전이 생기지 않음을 확인했다.

## 실제 실행 결과

기존 가상환경에서 의존성 동기화, 네트워크, 다운로드를 끄고 `uv run pytest tests/test_raw_archive_integration.py -q`를 실행했다. 종료 코드는 0이었다.

```text
..........                                                               [100%]
10 passed in 0.29s
```

승인된 reader들의 조합에 대한 통합 회귀 시험이다. raw reader는 Veri 검토를 통과해 `dfafe23cd4821fe1e9069040ffe15e5b89a7b3db`로 저장됐다. 이번에는 기존 구현을 수정할 결함이 재현되지 않았다.

## Veri 최종 확인

raw→압축→CSV→단일 fixture 게시 호출 순서의 통합 회귀시험은 Veri 1차 검토에서 명시적 통과했다. 표적 시험 10개를 임시 fixture로 독립 실행해 모두 통과했으며, 설명 주석의 한글 작성과 시험 의도 일치를 확인했다. 문서의 raw reader 검토 대기 표현도 승인·저장 완료 상태로 갱신됐다. 작성자 전체 시험 기록은 이번에 독립 재현하지 않았다.

승인은 테스트용 harness의 순서와 실패 시 상태 보존에 한정한다. HeldLock은 시험용이며 실제 PostgreSQL 잠금·최종 Parquet 분할·v12 run manifest/활성 포인터/공유 잠금·1단계 전체 게이트의 통과가 아니다. 원본 데이터 및 서비스에는 접근하지 않았다.

## 후속 범위

이 harness는 합성 입력에 대한 게시 호출 순서만 검증한다. 최종 bronze 분할, Parquet 출력, 운영 파이프라인, run manifest, active pointer, global bronze split lock은 검증 범위 밖이다. 현재 시험은 기존 `LocalBackend(lake)` 생성자를 사용하므로 필수 쓰기 정책 통합이 적용될 때 시험 fixture에 정책 인자를 추가해야 한다.

# 1단계 Kaggle 다운로드 기록

## 사용자 선택과 출처

사용자가 Kaggle 다운로드를 선택했다. REES46 공식 목록 https://rees46.com/en/datasets 의 Multi-category 항목이 동일 Kaggle 데이터셋을 연결함을 확인했다.

- 데이터 페이지: https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store
- 페이지 라이선스: `Data files © Original Authors`; CLI: `copyright-authors`.
- 페이지는 무료 이용 및 데이터 페이지와 https://rees46.com/ 양쪽 출처 링크 표기를 요구한다. 원본은 Git에 넣거나 재배포하지 않는다.
- 공개 파일 조회·다운로드가 인증 없이 성공했다. 자격 증명을 만들거나 수집하지 않았다.

## 실제 실행

공식 Kaggle CLI를 프로젝트와 분리된 uv tool 환경에 설치했다.

```sh
uv tool install 'kaggle==2.2.5' --python 3.13 --with 'six==1.17.0'
kaggle datasets files mkechinov/ecommerce-behavior-data-from-multi-category-store --csv
kaggle datasets download mkechinov/ecommerce-behavior-data-from-multi-category-store -f 2019-Oct.csv -p "$TMPDIR/kaggle-stage1-2019-10" -q
```

첫 설치 후 CLI 실행이 `ModuleNotFoundError: six`로 실패했다. Python으로 six 부재와 kaggle 메타데이터의 직접 의존성 누락을 확인한 뒤 명시적 six 의존성을 추가했고 CLI 실행·파일 조회·다운로드가 성공했다. 프로젝트 pyproject.toml·uv.lock은 변경하지 않았다.

## Python 검증 결과

- 기록 시각(UTC): `2026-11-19T02:36:10.376545+00:00` (다운로드 시작/종료 시각은 별도 측정하지 않음).
- 압축 원본: `2019-Oct.csv.zip` (Kaggle이 제공한 ZIP; gzip으로 재압축하지 않음).
- 압축 원본 크기: `1732595746` bytes.
- 압축 내부: `2019-Oct.csv` 단일 파일.
- 비압축 크기: `5668612855` bytes. Kaggle 파일 목록과 일치.
- ZIP 전체 멤버 CRC 검사: 통과 (`ZipFile.testzip() is None`).
- 압축 원본 SHA-256: `cb9a926bfe9317ed07044aa185f44771795e0d00489907bdd036ca434cacc4a8`.
- `lake_io.LocalBackend.ingest_raw(..., expected_sha256=...)`로 크기·해시 확인 및 덮어쓰기 거부 계약 아래 raw 보존 완료.
- raw 경로: `/home/skh/projects/ecommerce-log-data-platform/lake/raw/2019-Oct.csv.zip`.

자체 계산 SHA-256은 이후 변경 감지용이다. 게시자의 신뢰 가능한 체크섬과 대조한 정본성 검증으로 표현하지 않는다. CRC는 전송·압축 손상 검사이지 출처 인증이 아니다.

## 남은 작업

기획서 6.1의 gzip 스트리밍 리더를 Kaggle ZIP에도 적용할 세부 계약을 Alf와 확정해야 한다. 원본 ZIP을 보존하고 그 바이트 해시를 source_file_id로 사용하며 단일 CSV 멤버를 순차 파싱하는 안을 제안하되, 승인 전 파서 구현을 임의 확장하지 않는다.

행 수 대조·ID 전체 고유성·Parquet 날짜 분할·프로파일링은 아직 실행하지 않았다. 이 다운로드 검증만으로 1단계 게이트 통과를 주장하지 않는다. Veri는 다운로드·raw 보존 기록과 이전 이벤트 ID 기능을 명시적으로 통과 판정했다(높음·중간 지적 없음). Git 커밋·푸시는 하지 않았다.

## Veri 검토 및 실행 기록 보강

Veri는 보존 파일의 크기·단일 CSV 멤버·CRC·SHA-256·공식 출처·Git 제외 여부를 독립 확인했다. 과거 다운로드의 무인증 실행·six 보완·ingest_raw 호출 이력 자체를 독립 재현한 것은 아니라고 구분했다. 아래 실제 보존 호출과 로컬 영수증 위치 추가는 비차단 권고에 따른 문서 보강이며, 해당 보강 자체는 재검토 전이다.

실제 호출에 전달한 값(가독성을 위해 변수명을 풀어 표기, 재실행하면 원본 덮어쓰기 거부가 정상 동작):

```python
# 검증된 다운로드 원본을 복사하고 예상 SHA-256과 대조하여 raw에 보존한다.
from lake_io import LocalBackend

backend = LocalBackend("/home/skh/projects/ecommerce-log-data-platform/lake")
backend.ingest_raw(
    "/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/kaggle-stage1-2019-10/2019-Oct.csv.zip",
    "2019-Oct.csv.zip",
    expected_sha256="cb9a926bfe9317ed07044aa185f44771795e0d00489907bdd036ca434cacc4a8",
)
```

로컬 검증 영수증(원본 실행 시 작성, scratch의 자동 정리 대상이라 영구 로그가 아님):

- `/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/kaggle-stage1-2019-10/verification.json`: 다운로드 ZIP의 SHA-256·CRC·멤버 크기 검사 결과.
- 같은 디렉터리 `raw-receipt.json`: ingest_raw 성공 후 raw 위치·기록 시각·CLI·출처를 추가한 기록.

검증 절차는 Python hashlib로 압축 파일 전체를 8MiB 청크로 읽어 SHA-256을 계산하고, zipfile로 단일 멤버 이름·비압축 크기를 단언한 뒤 `ZipFile.testzip() is None`을 단언했다. 결과 수치는 이 문서에 보존한다.

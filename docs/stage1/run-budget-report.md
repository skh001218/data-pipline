# v14 run 자원 검사 구현 보고

승인된 `docs/plan.md` v14 6.1a의 자원 검사와 후보 보호 필수 시험 10 중 측정기 범위를 구현했다. 기준은 사용자가 지정한 원격 커밋 `1526a7eb50a35dc752604543453c0dd442468b25`의 격리 사본과 기획 본문이다. 계약 v2의 세부 근거도 확인했다. [승인 기획서](../plan.md#61a-bronze-날짜-분할-계약-v11-1단계) · [후보 보호 근거](candidate-protection-contract-v2.md)

## 측정 계약

- `measure_run_outputs`는 `RunOutputStats(output_bytes, free_bytes)`를 반환한다. `check_run_budget`은 측정 후 기존 순수 함수 `check_output_budget`에 호출자가 넘긴 상한과 하한을 전달한다. 상한 초과, 하한 미만, 한도의 bool 입력은 실패하고 경계 동일값은 통과한다.
- `expected_partitions`의 각 `(dataset, partition)`은 staging 또는 version 중 한 위치에 일반 파일이 재귀적으로 최소 한 개 있어야 한다. 양쪽 디렉터리가 없거나 남은 디렉터리에 일반 파일이 없으면 `FileNotFoundError`가 발생한다. 집계에 사용한 파일 목록으로 존재를 판단하므로 0바이트 일반 파일도 존재 조건을 충족한다. `expected_partitions=()`인 빈 신규 run과 목록 밖 빈 파티션은 0바이트로 집계된다. 실제 열거가 집계 범위를 정하므로 목록 밖의 등록 데이터셋과 파티션도 포함된다. `data/_staging/<run_id>/<dataset>/<partition>/`과 `data/<dataset>/<partition>/v=<run_id>/`의 일반 파일 크기를 재귀 합산한다. 등록 파티션에 들어간 중간 Parquet와 기존 staging 시험에서 사용하는 `data/_staging/<run_id>/intermediate/`도 합산한다.
- 동일 파티션의 staging·version 공존, 예상 산출물 부재, 탐색 범위에서 관측된 권한·누락 오류, 심볼릭 링크와 특수 파일은 측정을 실패시킨다. 분류가 모호한 data 또는 run 하위 경로도 실패한다.
- 출력 합계의 제외 대상은 정확한 예약 메타데이터 디렉터리 `data/_manifests/`, 저장소의 별도 `raw/`, 다른 run 산출물, 선언된 spill이다. spill은 현재 run staging 디렉터리의 직하에 실제로 존재하는 전용 디렉터리의 정확한 경로를 전달한다. 등록 데이터셋 및 `intermediate`와의 충돌, 링크, 특수 파일, 다른 파일시스템은 실패한다. 해당 시점에 spill이 없으면 `()`을 전달한다.
- 가용 바이트는 `shutil.disk_usage(backend.data).free`를 사용한다. data가 없으면 실패하므로 시작 전 오케스트레이터가 lake_io에서 data를 준비해야 한다. 실패 후보, raw, spill, 메타데이터가 data와 같은 파일시스템에 있으면 점유량을 통해 실제 free 값에 반영된다.

구현과 시험은 신규 [run_budget.py](../../src/lake_io/run_budget.py) 및 [test_run_budget.py](../../tests/test_run_budget.py)에 있다.

## 실행 결과

실행 위치와 Python 모듈 검색 경로, pytest 설정, 임시 디렉터리는 격리 사본을 사용했다.

```bash
env TMPDIR="$PWD" PYTHONPATH="$PWD/src" PYTHONDONTWRITEBYTECODE=1 \
  /home/skh/projects/ecommerce-log-data-platform/.venv/bin/python -m pytest \
  -c pyproject.toml -p no:cacheprovider tests/test_run_budget.py \
  tests/test_resource_budget.py tests/test_staging_stats.py tests/test_run_staging_stats.py -ra
```

| 실행 | 실제 결과 |
| --- | --- |
| 기본 합계 RED | 신규 모듈 부재로 수집 오류 1건 |
| 기본 합계 GREEN | 통과 1건, 실패 0건, skip 0건 |
| 이동·분리·오류 확장 RED | 실패 12건, 통과 27건, skip 0건 |
| 확장 GREEN 및 기존 회귀 | 통과 104건, 실패 0건, skip 0건 |
| 최종 실행 | 신규 41건과 기존 65건 통과, 실패 0건, skip 0건 |

초기 읽기 전용 실행은 pytest 캡처에 필요한 임시 공간이 없어 시작에 실패했다. 이후 `TMPDIR`를 격리 사본으로 명시하고 승인된 실행에서 RED와 GREEN을 확인했다. 실제 작은 파일과 staging→version 디렉터리 rename으로 이동 전, 두 위치에 나뉜 시점, 이동 후의 합계를 확인했다. 다른 run의 실패 후보, raw, 메타데이터, spill을 둔 상태에서는 실제 `disk_usage`를 관측했다. 루트와 data의 가용량 차이 및 spill 하위의 다른 장치는 모의 값으로 검증했다.

## 호출 전제와 검증 범위

호출자는 해당 run의 writer와 이동이 멈춘 안정된 체크포인트에서 측정해야 한다. 승인 기획의 시점은 실행 시작 전, 중간·최종 배치 기록 후, 첫 게시 전, 각 파티션 게시 후, 활성화 직전이다. A의 게시 경로가 동일 파일시스템 rename 검증, 이동·측정 직렬화 및 전체 대상 잠금 유지를 담당한다. 측정기는 경로와 파일의 상태를 읽고 합계를 반환하는 역할이다.

이번 실행의 범위는 측정기와 기존 순수 budget·staging 회귀다. 다섯 호출 시점의 게시 연결, PostgreSQL 잠금·cleanup 경합, 실제 별도 마운트, 대용량 성능은 해당 통합 검증 범위다. 가용량은 측정 시점의 관측값이며 다른 프로세스의 사용량 변동과 ENOSPC 가능성은 남는다. 상한과 하한은 호출자가 지정한다.

## 부모 검산과 별도 검토 사본

부모가 구현·시험·보고서를 읽고 신규 및 기존 다섯 시험 파일을 실행하여 `107 passed in 0.33s`, skip 없음을 확인했다. 신규 세 파일의 EOF와 줄 끝 공백도 Python으로 검사했다.

A의 게시 코드가 동시 개발 중이므로 원격 승인 v14 커밋을 새로 추출한 `/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/run-budget-review-v14-1526a7e`에 이 기능의 세 파일만 복사해 고정했다. 이 사본은 A의 미검증 변경과 자격 증명을 포함하지 않는다. 같은 다섯 시험 파일을 별도 사본에서 다시 실행하여 `107 passed in 0.29s`, skip 없음을 확인했다. 이 결과는 Veri 검토 전 검산 기록이며 범위는 해당 다섯 시험 파일이다.

## Veri M1 대응

Veri는 기대 파티션의 마지막 일반 파일을 삭제한 뒤 디렉터리만 남으면 이전 측정기가 0바이트로 성공하는 문제를 M1으로 지적하고 통과를 보류했다. 부모의 독립 probe는 staging·version 양쪽에서 `DID NOT RAISE FileNotFoundError`를 재현했다.

두 위치에서 0바이트 파일을 생성하고 존재 검사를 통과시킨 뒤 파일만 삭제하는 회귀를 추가했다. 파일 삭제 후 목록 밖 파티션의 합계는 0바이트이며, 같은 파티션을 기대 목록에 넣으면 실패한다. 수정은 각 파티션의 기존 스캔 결과를 합계와 파일 존재 검사에 함께 사용한다. 파일 내용과 Parquet 형식 검증은 이 측정 계약의 외부에 있다.

| 실행 | 실제 pytest 출력 |
| --- | --- |
| 부모 독립 probe 수정 전 | `2 failed in 0.03s`, 두 케이스 모두 `DID NOT RAISE FileNotFoundError` |
| 통합 사본 신규 회귀 RED | `2 failed in 0.20s`, 두 케이스 모두 `DID NOT RAISE FileNotFoundError` |
| 통합 사본 수정 후 기존 107건 + 신규 2건 + 부모 probe 2건 | `111 passed in 0.36s`, 실패 0건, skip 0건 |

최종 실행은 위 명령의 시험 대상에 `tests/test_staging_scan_errors.py`와 부모가 작성한 `/home/skh/.hermes/profiles/ub370-ube0c/cache/scratch/test_run_budget_missing_probe.py`를 추가했다. 이 결과의 대상은 통합 격리 사본이다. 별도 검토 사본 반영은 부모 재검산 후 진행된다.

부모가 M1 수정 diff를 확인하고 통합 사본에서 같은 범위를 직접 실행해 `111 passed in 0.51s`를 확인했다. 이후 수정된 세 파일만 이 고정 검토 사본에 반영하고 동일 명령을 다시 실행해 `111 passed in 0.33s`, skip 없음을 확인했다. 부모 probe는 수정하지 않았고 신규 세 파일의 공백 검사를 다시 통과했다. 당시 M1에 대한 Veri 재검토 전이었으며, A의 게시·잠금 후보는 이 사본에 포함하지 않았다.

## Veri M1 재검토 통과 및 최종 전달 검사

M1 수정은 Veri 재검토에서 명시적 통과했다. 고정 사본의 저장소 내 다섯 시험 파일 109건과 외부 부모 probe 2건을 함께 독립 실행해 `111 passed`, skip 없음을 확인했다. 외부 probe는 이번 저장소 커밋에 포함하지 않는다. 별도 직접 검산으로 staging·version에서 0바이트 파일의 존재는 허용하고 마지막 파일 삭제 후에는 실패함을 확인했으며, 기대 파티션의 스캔이 1회임을 관측했다.

최신 원격 main 기반의 별도 clone에 승인 3파일만 복사했다. 원본 코드·시험 SHA-256을 인계값과 대조했고 수정하지 않았다. 새 `.venv`에서 `uv sync --frozen --offline` 및 lock 검사(12개 패키지)가 성공했으며 실제 모듈 경로와 PyArrow 26.0.1 / DuckDB 2.0.0을 확인했다. 이 새 환경의 저장소 내 표적 회귀는 `109 passed`, 전체 스냅샷 회귀는 `558 passed`, 모두 skip 없음이었다. 전체 회귀에는 기존 Docker/PostgreSQL·비밀값 검사도 포함되지만, A의 새 잠금·게시 코드에 대한 수용 시험을 실행한 것은 아니다.

승인은 안정된 체크포인트의 B 측정기와 순수 예산 비교에 한정한다. A의 측정 직렬화·전체 잠금·동일 파일시스템 rename·호출 시점 연결, 실제 별도 마운트·운영 규모 성능 및 후보 보호 전체 게이트는 미검증이다. 기존 사본과 공유 작업트리는 변경하지 않고 별도 clone에서만 저장·전달했다.

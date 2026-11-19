# 1단계 데이터셋 읽기 이름과 쓰기 정책

Veri 승인 커밋 `ccdebf5`의 기획서 v10 9.1과 6.3을 기준으로 구현했다. 작업 시작 시 HEAD는 `ff33ebb`였으며, 두 커밋의 `docs/plan.md`가 동일함을 확인했다.

## API 계약

- `fault_dataset(batch_id, layer)`는 내장 `str`인 소문자 SHA-256 hex 64자와 고정 레이어 `bronze`, `silver`, `quarantine`, `tmp`, `eval` 중 하나를 받아 `fault_test__<batch_id>__<layer>`를 생성한다. 값과 타입을 정규화하지 않으며 잘못된 인자는 `ValueError`다.
- `validate_dataset_name(name)`은 독립 읽기 검증 함수다. `REAL_DATASETS` 또는 위 규칙에 정확히 일치하는 모든 fault 배치의 이름을 입력 문자열 그대로 반환한다. 등록되지 않은 이름과 잘못된 타입은 `ValueError`다.
- `DatasetPolicy(mode, batch_id=None)`의 `mode`는 필수다. `fault_test`에는 유효한 `batch_id`가 필요하다. `real`과 `maintenance`에서 `None`은 배치가 없음을 뜻하며 배치 값은 허용하지 않는다. 잘못된 모드·배치에는 `ValueError`, 필수 모드 누락에는 `TypeError`가 발생한다. 생성 후 필드 대입과 삭제는 frozen 모델이 거부한다.
- `policy.validate_write(operation, name)`은 허용된 연산에서 입력 이름을 그대로 반환한다. 알 수 없는 연산, 등록되지 않은 이름, 해당 정책에서 거부되는 쓰기는 `ValueError`다. fault 쓰기는 배치 내부에서 생성된 다섯 이름의 집합과 전체 일치로 판정한다.

| 정책 | staging | publish | cleanup |
| --- | --- | --- | --- |
| `real` | 고정 real 이름 | 고정 real 이름 | 고정 real 이름 |
| `fault_test` | 현재 배치의 다섯 이름 | 현재 배치의 다섯 이름 | 현재 배치의 다섯 이름 |
| `maintenance` | 거부 | 거부 | 모든 등록 읽기 이름 |

읽기 범위는 세 모드와 무관하므로 다른 fault 배치와 real 입력을 포함한다. replay는 기획대로 `real` 정책의 `bronze_stream`을 사용한다.

## 실제 시험 출력과 TDD 근거

구현 전에 새 시험 파일만 실행했고, 정책 모듈이 없어 모든 사례가 실패했다. 기존 uv 환경에서 의존성 동기화, 네트워크, 환경 파일 로딩, pytest 캐시 및 바이트코드 생성을 비활성화했다.

```text
$ uv run pytest tests/test_dataset_policy.py -q
FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF [ 59%]
FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF                        [100%]
121 failed, 1 warning in 0.48s
```

초기 경고는 pytest 매개변수에 전달한 `zip` iterator에서 발생했다. 이를 튜플로 바꾸고 정책을 구현한 뒤 같은 명령을 다시 실행했다.

```text
$ uv run pytest tests/test_dataset_policy.py -q
........................................................................ [ 59%]
.................................................                        [100%]
121 passed in 0.10s
```

검증에는 다섯 레이어, real 이름과 두 fault 배치의 읽기, 세 모드·세 연산의 허용표, 잘못된 타입과 배치 형식, 접두가 비슷한 비등록 이름 및 정책 필드 변경·삭제 거부가 포함됐다.

## Veri 최종 확인

독립 데이터셋 이름·쓰기 정책 모델 한 기능은 Veri 1차 검토에서 명시적 통과했다. 표적 시험 121개를 독립 실행해 모두 통과했으며, 설명 주석·docstring의 한글 작성과 코드 일치를 확인했다. 과거 TDD와 작성자 전체 시험 기록은 이번에 독립 재현하지 않았다. 이 승인은 LocalBackend 정책 강제 통합·실제 삭제/잠금/pin·4단계 배치 ID 계산 또는 1단계 전체 게이트의 통과를 의미하지 않는다. 기획서 v11의 별도 검토 결과와 무관하게 이번 저장 범위는 승인된 v10의 독립 정책 모델이다.

## 미검증 범위

`LocalBackend` 생성자와 staging·publish·cleanup 호출부 통합은 후속 작업이다. maintenance 권한을 연결할 때도 현재 버전·보존 기간 내 직전 버전·pin 버전을 삭제하지 않는 기존 `LocalBackend.cleanup` 보호, 잠금 확인, tombstone 기록을 그대로 유지한다. 실제 버전 삭제, 잠금, fault 실행 전후 real·DW 무변경 검증은 이번 시험 범위 밖이다. 배치 ID는 형식만 검증하며 4단계 계산과 canonical JSON은 구현 범위 밖이다.

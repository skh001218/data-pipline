# 1단계 real 데이터셋 이름 검증 보고서

## 완료 범위

기획서 v9 6.3의 real 고정 허용 목록과 독립 검증 함수만 완료했다. `lake_io.datasets.REAL_DATASETS`는 `bronze_real`, `bronze_stream`, `silver_events`, `quarantine_bronze_split`, `quarantine_silver`를 담은 `frozenset`이다. `validate_real_dataset(name)`은 내장 문자열 전체를 목록과 비교해 일치한 입력을 그대로 반환한다. 경로, 미등록 이름, 접두가 유사한 이름, fault 이름, `None`, 비문자열은 `ValueError`로 거부한다.

## 테스트 결과

기존 가상환경에서 동기화, 네트워크, 다운로드를 비활성화하고 아래 명령을 실행했다.

```sh
uv run pytest tests/test_dataset_registry.py -q
```

- 구현 전에는 `lake_io.datasets`가 없어 `ModuleNotFoundError`로 테스트 수집이 실패했다. 종료 코드는 2였다.
- 구현 후에는 33개 테스트가 통과했다. 종료 코드는 0이었다.
- 2026-11-19 Full Access 적용 후 같은 표적 시험을 재실행했다. 33개가 0.03초에 통과했고 종료 코드는 0이었다.

## 남은 통합과 차단 사항

레지스트리 전체와 우회 차단은 미완료다. fault 이름 생성과 검증, 실행 모드 및 배치별 쓰기 정책, LocalBackend에 정책을 강제 적용하는 작업과 통합 음성 시험이 남아 있다.

초기 구현 당시 미정이던 `fault_batch_id` 형식·계산 계약과 저장소 쓰기 정책은 기획서 v10 9.1에서 확정됐고 Veri 검토를 통과했다(문서 커밋 `ccdebf596b8f3fb6d36e1fd5cdeee0db5769dc70`). 형식은 소문자 SHA-256 hex 64자이며 계산 구현은 4단계다. 이번 기능에는 fault 이름 생성·검증 및 정책 강제 통합을 포함하지 않는다.

## Veri 검토 결과

real 고정 허용 목록과 독립 검증 함수 한 기능은 Veri 1차 검토에서 명시적 통과했다. 표적 시험 33개를 독립 실행해 전부 통과했고, 설명 주석·docstring의 한글 작성과 코드 일치도 확인했다. 앞선 TDD 수집 실패 과정은 작성자 기록이며 Veri가 독립 재현한 것은 아니다. 전체 레지스트리·우회 차단 또는 1단계 전체 게이트의 통과를 의미하지 않는다.

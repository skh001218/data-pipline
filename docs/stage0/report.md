# 0단계(준비) 결과 보고 — 2026-11-19 (리뷰 1차 반영본)

> 1차 보고(커밋 f482d1e)에 대한 Veri 검토(높음 2·중간 3·낮음)를 반영했다. 항목별 대응은 [`review-1-response.md`](review-1-response.md).

## 산출물
| 산출물 | 위치 |
|---|---|
| 기준 환경 측정 | `docs/stage0/baseline.md` (+ 아래 메모리 기준) |
| 버전 호환표(후보)·lock | `docs/stage0/versions.md`, `pyproject.toml`, `uv.lock`, `.python-version` |
| smoke test 스택 | `compose.yaml`(이미지 태그+다이제스트 고정), `.env.example` (`.env`는 git 제외, 권한 600) |
| 저장소 인터페이스 | `src/lake_io/` (`LocalBackend`, `PartitionLock`) |
| 시험 | `tests/` (pytest 25개) |
| 비밀값 검사 | `scripts/secret-scan.sh`, `scripts/install-git-hooks.sh`(pre-commit 훅) |
| Docker 설치 | `scripts/install-docker-wsl.sh` |

## smoke test 결과 (기획서 9.5의 0단계 항목)
실행: `docker compose up -d --wait postgres && uv run pytest -v` → **25 passed** (전체 3회 반복, 호스트 저장소 시험만 따로 5회 반복 모두 통과)

| 9.5 / 8.5 항목 | 시험 | 결과 |
|---|---|---|
| Docker | `hello-world`, compose 실행 | 통과 |
| Python 가상환경 | `uv sync` (Python 3.13.18) | 통과 |
| PostgreSQL 접속 | `test_postgres_connect` (server_version 18.x) | 통과 |
| 컨테이너별 권한 | worker 컨테이너가 쓴 파일의 소유자 = 호스트 UID/GID, 권한 644(umask 022) | 통과 |
| 비수집기 raw 쓰기 거부 | worker가 `/lake/raw` 쓰기 → 읽기 전용 오류 | 통과 |
| 수집기 raw 덮어쓰기 거부 | collector 같은 이름 재수집 → `RawExistsError`, 원본 유지. collector의 data 쓰기도 거부 | 통과 (컨테이너·호스트 둘 다) |
| 작성 도중 강제 종료 시 포인터 불변 | ① 두 번째 파일을 **절반만 쓴 상태**에서 신호를 받고 SIGKILL ② **버전 디렉터리 이동·임시 포인터 작성 완료, 포인터 교체 직전** 훅에서 신호를 받고 SIGKILL. 두 경우 모두 중단 지점 상태(절반 크기 파일 / 버전 디렉터리·임시 포인터 존재)를 확인한 뒤 종료 → 포인터·읽기 결과가 이전 버전 그대로 | 통과 |
| 게시 중 동시 읽기 | 별도 프로세스가 40개 버전을 연속 게시하는 동안 4개 스레드가 `reading()`으로 읽기 → 모든 읽기가 단일 버전의 파일만, 해시 일치, 여러 버전 관찰 | 통과 |
| 두 번째 작성자 거부 | 같은 파티션 advisory lock 두 번째 연결 거부, 다른 파티션 허용, 연결 종료 시 해제. **두 프로세스가 실제 잠금으로 게시 경쟁** → 두 번째 거부, 게시본은 첫 번째 것 | 통과 |
| 잠금 오류 경로 | 일반 트랜잭션 연결 거부, 본문 예외·잠금 연결 SQL 오류 시 원래 예외 전파+해제, 본문에서 연결 종료 시 해제, unlock 실패 시 연결 닫기 | 통과 |
| 정리 보호 | 순차: 현재 버전·보존 기간 내 직전 버전·pin 된 버전 보존 / 동시 pin: 같은 run 이 24개 파티션을 동시에 pin → 모두 보존 / 경쟁: 게시+정리(보존 0초)를 150회 도는 동안 6개 독자가 pin 후 파일 끝까지 읽기 → 오류 0, 정리 실제 발생(tombstone ≥100) | 통과 |
| 경로 안전 | `..`, 구분자, 심볼릭 링크 파티션 디렉터리 거부(정규화 경로 기준), **staging 안의 파일·디렉터리 심볼릭 링크는 게시 전에 거부하고 이전 포인터 유지** | 통과 |
| 잠금 강제 | 잠금 없이·다른 파티션 잠금으로·해제된 잠금으로 publish/cleanup 호출 → 거부 | 통과 |
| 버전 이름 재사용 거부 | 있는 버전·정리된(tombstone) 버전 이름으로 게시 → 거부 | 통과 |

### 시험이 결함을 잡는지 확인 (변형 시험)
`lake_io`·스크립트를 일부러 잘못 고친 사본으로 같은 시험을 돌렸다(저장소에는 포함하지 않음).
| 변형 | 결과 |
|---|---|
| 포인터를 임시 파일 없이 제자리에 조금씩 씀 (1차) | 동시 읽기 시험 실패 → 탐지 |
| 포인터를 먼저 바꾸고 버전 디렉터리를 나중에 이동 (1차) | 동시 읽기 시험 실패 → 탐지 |
| pin 뒤 포인터 재확인 제거 | 게시·정리 경쟁 시험 실패 → 탐지 (5회 중 5회) |
| pin 을 run 단위 공유 JSON(읽고-추가-교체)으로 되돌림 | 동시 pin 시험 실패 → 탐지 |
| staging 심볼릭 링크 검사 제거 | 심볼릭 링크 시험 2건 실패 → 탐지 |
| publish/cleanup 잠금 강제 제거 | 잠금 강제 시험 실패 → 탐지 |
| 1차 `secret-scan.sh`(H2 결함 포함) | 비밀값 검사 회귀 시험 5개 중 3개 실패 → 탐지 |

## 비밀값 검사
- gitleaks v8.30.1(태그+다이제스트 고정)로 git 이력과 작업 트리 검사: **누출 0건**.
- `--staged`(pre-commit) 경로: 변경 유무를 `git diff --cached --quiet` 종료 코드로 판단하고(0 없음 / 1 있음 / 그 밖은 오류로 실패), gitleaks 의 `git --pre-commit --staged` 모드로 검사한다.
- 회귀 시험(`tests/test_secret_scan.py`): staged 변경 없음 → 통과 메시지, **staged 파일 3,000개 정상 → gitleaks 실제 실행("no leaks found")**, 3,000개+가짜 토큰 1개 → exit 1, 추적 전 새 파일의 가짜 토큰 탐지·`.gitignore` 대상 제외, git 저장소가 아닐 때 실패 처리.
- 작업 트리 복사 단계는 실패를 숨기지 않는다(`|| true` 제거, 지운 추적 파일만 명시적으로 건너뜀).
- `.env`, `lake/`는 `.gitignore`로 제외 확인(`git check-ignore`).

## 메모리 기준 (PostgreSQL만 실행, 유휴)
| 항목 | 값 |
|---|---|
| 호스트 전체 | 15,677MiB 중 사용 2,130MiB, 사용 가능 13,547MiB |
| postgres 컨테이너 | 41MiB |
| Docker가 보는 자원 | CPU 8, 메모리 15.31GiB |
Airflow·Kafka·Spark 동시 실행 메모리는 해당 단계에서 측정한다(현재 미측정).

## 저장소 계약 사용 규칙 (코드로 강제되는 것 / 호출자 책임)
| 규칙 | 강제 방식 |
|---|---|
| publish·cleanup 은 같은 파티션 잠금을 잡은 상태에서만 | 코드가 거부(`LockRequiredError`) |
| 잠금은 전용 autocommit 연결에서만 | 코드가 거부(`ValueError`), `PartitionLock.connect()` 권장 |
| 독자는 `reading()`(또는 `pin_read`→`files_of`→`unpin`)으로만 읽기 | 호출자 책임. 디렉터리 직접 읽기 금지는 3단계 DAG 리뷰에서 확인 |
| 같은 버전 이름 재사용 금지 | 코드가 거부(버전 디렉터리·tombstone 확인) |

## 한계 (정직하게)
- 시험은 WSL ext4(리눅스 파일시스템)에서만 했다. `/mnt/c` 같은 Windows 드라이브에서는 rename·권한 동작이 다를 수 있어 lake를 두지 않는다(기획서 8.5).
- 전원 차단 수준의 내구성(fsync 효과)은 시험하지 않았다. 프로세스 강제 종료만 시험했다.
- 경쟁 시험은 무작위 스케줄에 의존한다. 반복 실행에서 실패가 없었고 결함 변형은 매번 잡혔지만, 모든 순서를 증명한 것은 아니다. 정리 보호의 정당성 근거는 `src/lake_io/local.py` 모듈 설명에 적었다.
- 독자가 비정상 종료하면 그 pin 이 남아 해당 버전이 정리되지 않는다(안전 쪽 실패). 오래된 pin 정리는 3단계 `weekly_maintenance`에서 실행 중 run 목록과 대조해 처리한다.
- 버전 후보 중 0단계에서 실행한 것은 Python·uv·Docker·PostgreSQL·psycopg·gitleaks뿐이다.

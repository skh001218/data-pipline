# 0단계(준비) 결과 보고 — 2026-11-19

## 산출물
| 산출물 | 위치 |
|---|---|
| 기준 환경 측정 | `docs/stage0/baseline.md` (+ 아래 메모리 기준) |
| 버전 호환표(후보)·lock | `docs/stage0/versions.md`, `pyproject.toml`, `uv.lock`, `.python-version` |
| smoke test 스택 | `compose.yaml`, `.env.example` (`.env`는 git 제외, 권한 600) |
| 저장소 인터페이스 | `src/lake_io/` (`LocalBackend`, `PartitionLock`) |
| 시험 | `tests/` (pytest 11개) |
| 비밀값 검사 | `scripts/secret-scan.sh`, `scripts/install-git-hooks.sh`(pre-commit 훅) |
| Docker 설치 | `scripts/install-docker-wsl.sh` |

## smoke test 결과 (기획서 9.5의 0단계 항목)
실행: `docker compose up -d --wait postgres && uv run pytest -v` → **11 passed** (3회 반복 모두 통과)

| 9.5 / 8.5 항목 | 시험 | 결과 |
|---|---|---|
| Docker | `hello-world`, compose 실행 | 통과 |
| Python 가상환경 | `uv sync` (Python 3.13.18) | 통과 |
| PostgreSQL 접속 | `test_postgres_connect` (server_version 18.x) | 통과 |
| 컨테이너별 권한 | worker 컨테이너가 쓴 파일의 소유자 = 호스트 UID/GID, 권한 644(umask 022) | 통과 |
| 비수집기 raw 쓰기 거부 | worker가 `/lake/raw` 쓰기 → 읽기 전용 오류 | 통과 |
| 수집기 raw 덮어쓰기 거부 | collector 같은 이름 재수집 → `RawExistsError`, 원본 유지. collector의 data 쓰기도 거부 | 통과 (컨테이너·호스트 둘 다) |
| 작성 도중 강제 종료 시 포인터 불변 | staging 중 SIGKILL / 버전 디렉터리 이동·임시 포인터 작성 후 SIGKILL → 포인터·읽기 결과가 이전 버전 그대로 | 통과 |
| 게시 중 동시 읽기 | 별도 프로세스가 40개 버전을 연속 게시하는 동안 4개 스레드가 읽기 → 모든 읽기가 단일 버전의 파일만, 해시 일치, 여러 버전 관찰 | 통과 |
| 두 번째 작성자 거부 | 같은 파티션 advisory lock 두 번째 연결 거부, 다른 파티션 허용, 첫 연결 종료 시 잠금 해제 | 통과 |
| 정리 보호 | 현재 버전·보존 기간 내 직전 버전·실행 중 run이 등록한 읽기 버전은 삭제 안 함, 등록 해제 후 삭제 | 통과 |
| 경로 안전 | `..`, 구분자, 심볼릭 링크로 lake 밖을 가리키는 경로 거부(정규화 경로 기준) | 통과 |

### 시험이 결함을 잡는지 확인 (변형 시험)
`lake_io`를 일부러 잘못 고친 사본으로 같은 시험을 돌렸다(저장소에는 포함하지 않음).
| 변형 | 결과 |
|---|---|
| 포인터를 임시 파일 없이 제자리에 조금씩 씀 | 동시 읽기 시험 실패 → 탐지 |
| 포인터를 먼저 바꾸고 버전 디렉터리를 나중에 이동 | 동시 읽기 시험 실패 → 탐지 |

## 비밀값 검사
- gitleaks v8.30.1로 git 이력과 작업 트리 검사: **누출 0건**.
- 양성 대조: 가짜 GitHub 토큰 형식을 넣은 임시 파일은 1건 탐지(exit 1) — 검사가 실제로 동작함을 확인.
- `.env`, `lake/`는 `.gitignore`로 제외 확인(`git check-ignore`). pre-commit 훅으로 커밋 직전 staged 파일 검사.

## 메모리 기준 (PostgreSQL만 실행, 유휴)
| 항목 | 값 |
|---|---|
| 호스트 전체 | 15,677MiB 중 사용 2,130MiB, 사용 가능 13,547MiB |
| postgres 컨테이너 | 41MiB |
| Docker가 보는 자원 | CPU 8, 메모리 15.31GiB |
Airflow·Kafka·Spark 동시 실행 메모리는 해당 단계에서 측정한다(현재 미측정).

## 한계 (정직하게)
- 시험은 WSL ext4(리눅스 파일시스템)에서만 했다. `/mnt/c` 같은 Windows 드라이브에서는 rename·권한 동작이 다를 수 있어 lake를 두지 않는다(기획서 8.5).
- 전원 차단 수준의 내구성(fsync 효과)은 시험하지 않았다. 프로세스 강제 종료만 시험했다.
- 정리(cleanup)와 읽기 등록 사이의 경쟁은 "정리 작업도 같은 PartitionLock을 잡고, 독자는 읽기 전에 등록한다"는 호출 규칙에 의존한다. 이 규칙은 3단계 DAG 구현에서 지켜야 한다.
- 버전 후보 중 0단계에서 실행한 것은 Python·uv·Docker·PostgreSQL·psycopg·gitleaks뿐이다.

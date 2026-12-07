# 게임 데이터 데모

합성 `players`와 `matches`를 시간 기준으로 읽어 일별 플레이 수, 고유 플레이어 수, 점수 합을 만드는 데모다. 저장소의 코드는 운영 설치나 사용 승인과 별개다.

- `game-source/`: PostgreSQL 18.7의 `elp_ops` 전용 시험 인스턴스에서 실행할 합성 데이터 생성 SQL이다. `wal_level=logical`을 요구하며 기존 스키마를 덮어쓰지 않는다. `test-fixture.sh`는 네트워크와 호스트 포트를 사용하지 않는 새 컨테이너로 생성·롤백을 검증한다. `oracle.py`는 실제 조회와 비교할 독립 계산이다.
- `storage/`: 데모 전용 Compose 설정과 로컬 파일로 인증 입력을 받는 코드다. 사용 전 충돌 없는 새 시험 환경을 확보한다. `storage-contract.example.json`을 로컬 `storage-contract.json`으로 복사하고 필요한 계정과 로컬 인증 파일은 저장소 밖에서 관리한다. 파일에는 승인 참조나 인증 값을 기록하지 않는다. 게임 읽기 역할은 운영 측에서 별도 생성하고 합성 원천 SELECT만 허용해야 한다.
- `game-batch-gold/`: 합성 스냅샷을 읽어 전용 Iceberg 작업 영역과 Gold 결과를 만드는 코드다. `psycopg`, `pyarrow`, `pyiceberg`가 있는 격리 Python에서 `batch.py --help`로 실행 옵션을 확인한다. 기존 데이터 마트·이미 실행 중인 데모를 대상으로 실행하지 않는다.
- `realtime/`: 기존 저장소의 실시간 소스와 별도로 빌드한 JAR를 데모 전용 저장소에 연결하는 Compose 확장이다. 기획 기준 커밋 `21403885b3344aed1645021637d61226652e1d39`의 `realtime/` 소스를 `realtime/baseline/`에 준비하고 `baseline/jvm/target/realtime-0.1.0.jar`를 빌드해야 한다. 빌드 결과와 입력 데이터는 저장소에 포함하지 않는다. 현재 `main`에서 임의로 재빌드한 JAR을 기존 검증과 같은 것으로 취급하지 않는다.

## Slack 응답과 전용 실행 환경

`slack-readable-template.patch`는 기존 격리 Slack 릴리스 소스의 게시자·차트 표현·재현 시험에 적용하는 소스 패치다. 이 저장소의 루트나 공유 Hermes 설치에 적용하지 않는다. 원본 릴리스에서 dry-run이 통과할 때만 별도 후보를 만들고 합성 전송으로 확인한다.

상시 Gateway는 설치 소스의 승인 경계에서 `open_boundary(source, home, data)`를 연다. 게임 경계는 `game_synthetic`에 한정하며 승인된 읽기 전용 Gold 공급자가 없으면 닫혀 있어야 한다. 조회와 마트 초안은 같은 Slack 스레드에 귀속하고, 확정 게시 권한은 기존 승인 흐름에 남긴다. 전용 Gateway, 스레드 전달, Desktop 연결 상태, Codex 구독 OAuth는 설치별 검증 대상이다. 이 저장소 예시는 전용 설치를 만들거나 업데이트하지 않는다. 설치 경로·권한·백엔드가 고정된 별도 인계 없이 운영 후보의 패치를 적용하지 않는다.

기존 전용 설치에서는 연결 상태와 Gold 읽기 전용 조회까지만 관측했다. 실제 멘션, 조회 응답, 마트 초안, 세션 유지와 일반 인사 동작은 여기서 확인하거나 완료로 판정하지 않는다.

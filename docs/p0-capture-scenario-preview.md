# P0 CDC·겹침 증분 시나리오 미리보기

기존 `scripts/prepare_p0_pg_once.py`가 해시 검증을 마친 **동일 fixture 바이트**를
두 순수 시나리오 빌더에 전달한다. 출력 `scenario_preview`의 SQL/인자/순서는
검토용이며 이 명령에 실행기·데이터베이스 드라이버·컨테이너 호출은 없다.
`authorization=not_granted`, `native_status=not_run`, `decoder=null`은 유지한다.

- CDC: INSERT/UPDATE/DELETE는 별도 커밋으로 배치한다. 소비 재시작은 PG 서버
  재기동이 아니다. 체크포인트와 내구 저장소를 별도 관측해야 하며, 미리보기의
  정수 순번은 PostgreSQL LSN으로 제출할 수 없다. 저장 전, 저장 후 위치 전진 전,
  재시작·재전달, 최종 행을 기존 오라클로 대조한다. 네이티브에서는 슬롯 시작점에
  연결된 스냅샷과 커밋 위치를 바인딩해야 한다.
- 증분: 첫 조회까지 앞선 키의 writer를 열린 상태로 두고, 뒤 키부터 커밋한다.
  fixture의 `commit_time`은 지연 커밋 순서를 기술하며 실제 PostgreSQL MVCC나
  벽시계 관측을 대신하지 않는다. 15분 겹침은 사례 값이며, 밖으로 밀린 키를
  누락 0으로 세지 않는다. 전체 키 대조와 복구는 이 합성 범위에 한정한다.

## 디코더·로컬 이미지 범위

v19 §18.2.2 및 P0가 허용한 **두 후보만** 유지한다. 새 이미지 다운로드 또는 플러그인
설치를 전제하지 않을 때 첫 평가 우선순위는 PostgreSQL 내장 `pgoutput`이다.
[PG18 논리 복제 프로토콜](https://www.postgresql.org/docs/18/protocol-logical-replication.html)에
따라 publication과 바이너리 메시지 처리가 필요하며, 텍스트 출력 함수로 대체하거나
기존 커서가 이 경로를 지원한다고 가정하지 않는다. [wal2json upstream](https://github.com/eulerto/wal2json#introduction)의
JSON 출력·SQL API 경로는 **승인된 로컬 이미지에 호환 플러그인이 이미 있음이 입증된 경우**의
대안이다. [공식 예제](https://www.postgresql.org/docs/18/logicaldecoding-example.html)의
`test_decoding`은 동작 설명용일 뿐 v19 선택지나 합격 증거가 아니다.
[슬롯과 스냅샷 공식 설명](https://www.postgresql.org/docs/18/logicaldecoding-explanation.html)에
따라 실제 재시작에서는 체크포인트와 재전달을 별도로 확인한다.

기존 G13 준비 기록에 나타난 `postgres:18.7`은 발견 근거일 뿐, 그 운영 컨테이너나
권한을 재사용할 근거가 아니다. [PostgreSQL 공식 이미지 설명](https://hub.docker.com/_/postgres)의
18 기본 PGDATA는 `/var/lib/postgresql/18/docker`, 선언 볼륨은 `/var/lib/postgresql`이다.
사전 승인 때 실제 로컬 전체 이미지 ID, `postgres` UID/GID, 볼륨 목록과 플러그인·
클라이언트 적합성, 생성 후 네트워크·포트·tmpfs·CPU·메모리 상한 및 소유권을
별도 확인해야 한다. 현 단계에서는 이미지와 디코더가 검증되지 않았다.

# 실시간 R0 가능성 실험

2026-12-01 KST에 v21 §14의 실험을 이 실행 소유의 Compose 프로젝트 `elp-rt-78ef44`에서 수행했다.

| 항목 | 판정 | 실제 근거 |
|---|---|---|
| Kafka 왕복 | 가능 | 새 토픽에 넣은 세 레코드를 순서대로 읽었고 파티션 0의 끝 오프셋은 3이었다. |
| ① Fluent Bit 전달·재시작 | 가능, Kafka 확인 응답 브리지 사용 | 네이티브 출력은 정상 재시작 전·후 64줄이 일치했지만 브로커 확인 전 손실 가능성이 있다. Fluent Bit 4.0.0은 브리지 중단 중 강제 종료 후 기존 청크를 읽다가 `SIGSEGV`로 실패했다. 4.2.3과 브리지 조합에서는 강제 종료 전·후 32/32줄씩 원문 일치, 오프셋 `[267, 331)`, 누락·중복 0건을 확인했다. |
| ② Flink → Iceberg 체크포인트 복구 | 가능 | 첫 체크포인트로 복원하자 미확정 레코드 세 건만 재생됐다. 별도 로컬 Iceberg 카탈로그의 커밋된 행은 기대 ID 5건과 일치했다. |
| ③ Flink → ClickHouse 멱등 쓰기 | 가능, `FINAL` 조회 기준 | 재생한 세 건을 각각 두 번 썼고, 같은 키에 낮은 revision을 다시 쓴 뒤에도 `FINAL`은 한 행의 최신 revision을 반환했다. |
| ④ Schema Registry 호환성 | 가능, `FULL` 기준 | 실제 Avro 스키마와 기본값 있는 필드 추가를 등록했다. 필수 필드 삭제와 `string` → `long` 변경은 각각 HTTP 409였다. 등록된 버전은 1·2였다. |

## Compose 기동과 볼륨 확인

- 이전 Kafka 로그의 `/tmp/kraft-combined-logs/bootstrap.checkpoint.tmp` 예외를 확인했다. Kafka 4.0.0의 기본 사용자 `1000:1000`가 쓸 수 있는 이미지 경로 `/var/lib/kafka/data`를 사용하고, 기존 `elp-rt-78ef44_kafka`와 다른 새 볼륨 `elp-rt-78ef44_kafka-data`를 연결했다. 기동 후 이 경로는 `1000:0 775`였고, `meta.properties` 생성과 Kafka `healthy` 상태를 확인했다. 기존 볼륨도 목록에 남아 있다.
- Flink JVM은 UID 9999로 실행된다. 기존 양쪽 마운트는 `0:0 755`였고 UID 9999의 쓰기 검사에서 실패했다. 초기화 서비스는 공유 볼륨 루트만 `9999:9999`로 설정하고 종료 코드 0으로 끝났다. 실행 중인 두 컨테이너에서 `9999:9999 755`와 쓰기 권한을 확인했다. JobManager가 쓴 `JM`을 TaskManager가 읽고, TaskManager가 쓴 `TM`을 JobManager가 읽었다.
- 첫 시작은 Kafka와 Flink 초기화에 성공했고 Registry의 `127.0.0.1:18081` 바인딩에서 주소 충돌로 종료 코드 1을 반환했다. 이 프로젝트에 `RT_REGISTRY_PORT=28081`을 지정해 Registry만 시작했다. 이 설정을 후속 Compose 명령에도 전달한다. Flink REST는 기존 `127.0.0.1:28082`에서 응답했다.
- 두 기동 직전 `MemAvailable`은 각각 9,729,684 KiB와 8,449,692 KiB였다. 첫 호출의 서비스 메모리 상한 합계는 2,032 MiB였고 재시도에서 새로 시작한 Registry는 768 MiB였다. 요청한 여유 4 GiB와 새 작업 상한 8 GiB를 충족했다.
- 최종 확인 시 Kafka, Registry, Flink, ClickHouse, Redis는 실행 중이었다. 실험용 Flink 작업 두 개는 `CANCELED`로 끝났다. 이 실험의 Kafka 토픽, Registry subject, ClickHouse 테이블과 공유 볼륨의 `r0/` 증거가 남아 있다.

## 실행 명령과 결과

Compose 명령은 기존 컨테이너의 `RT_LOG_DIR` 및 `RT_JOB_DIR=./flink/target`을 사용해 실행했다.

```sh
docker compose -p elp-rt-78ef44 -f realtime/compose.yaml config -q
docker compose -p elp-rt-78ef44 -f realtime/compose.yaml up -d kafka registry flink-state-init
RT_REGISTRY_PORT=28081 docker compose -p elp-rt-78ef44 -f realtime/compose.yaml up -d --no-deps registry
RT_REGISTRY_PORT=28081 docker compose -p elp-rt-78ef44 -f realtime/compose.yaml ps -a
```

최초 환경 변수 없는 `ps -a`는 필수 `RT_LOG_DIR` 보간 오류로 종료했다. 기존 마운트에서 값을 확인한 뒤 다시 실행했다. `docker logs`에서 Kafka KRaft 초기 포맷 실패, 새 경로의 파티션 생성, Registry 등록과 거부를 확인했다. `docker inspect`, `docker volume ls` 및 `docker exec --user 9999:9999`로 소유권, 마운트와 양방향 쓰기를 확인했다. `docker stats --filter`와 PID 필드를 뺀 `docker top` 호출도 실패해 각각 컨테이너 ID 목록과 기본 출력으로 재조회했다.

프로브는 Python 표준 라이브러리와 Docker CLI를 사용하며, Flink에 제출하는 독립 JAR 빌드에는 JDK 17과 Maven이 필요하다. 아래의 `R0_BUILD_DIR`과 `R0_CACHE_DIR`은 절대 경로다. 실제 실행에는 임시 디렉터리의 JDK 17.0.16, Maven 3.9.11 및 빌드 경로를 사용했다. `py_compile`은 시스템 Python 3.14.9와 프로젝트 Python 3.13.18에서 통과했다. 두 `--help`와 Maven `package`도 성공했다. Maven Shade는 중복 라이선스·메타데이터 리소스 및 모듈 기술자를 경고했다.

```sh
PYTHONPYCACHEPREFIX="$R0_CACHE_DIR" python3 -m py_compile realtime/r0/probes.py realtime/r0/checkpoint.py
python3 -B realtime/r0/probes.py --help
python3 -B realtime/r0/checkpoint.py --help
MAVEN_OPTS=-Xmx384m mvn -B -ntp -f realtime/r0/pom.xml -Dr0.build.dir="$R0_BUILD_DIR" package
python3 -B realtime/r0/probes.py
python3 -B realtime/r0/checkpoint.py "$R0_BUILD_DIR/realtime-r0-1.0.jar"
```

두 Python 프로브는 종료 코드 0을 반환했다.

```text
Kafka PASS topic=r0_26a1d3000e70 records=['r0-kafka-a', 'r0-kafka-b', 'r0-kafka-c'] end_offset=3
Registry PASS FULL ids=1,2 versions=[1, 2] required_removal=409 type_change=409
ClickHouse PASS table=rt.r0_26a1d3000e70 revisions=[1,2,2,1] FINAL='2\tnew'
Flink probe run=r0_4313ffb2be18 topic=r0_4313ffb2be18 clickhouse=rt.r0_4313ffb2be18
Flink job=2cac27dc028ecd914ed6a036b1951f17 restore=None
Flink checkpoint id=1 path=file:/opt/flink/rt-state/r0/r0_4313ffb2be18/checkpoints/2cac27dc028ecd914ed6a036b1951f17/chk-1
Iceberg committed before replay ids=['a', 'b']
Flink first job CANCELED; Iceberg ids=['a', 'b']; ClickHouse FINAL='3\t3'
Flink job=08685a22ffad9f2056f78e5e577df174 restore=file:/opt/flink/rt-state/r0/r0_4313ffb2be18/checkpoints/2cac27dc028ecd914ed6a036b1951f17/chk-1
Flink checkpoint id=2 path=file:/opt/flink/rt-state/r0/r0_4313ffb2be18/checkpoints/08685a22ffad9f2056f78e5e577df174/chk-2
Flink→Iceberg PASS ids=['a', 'b', 'c', 'd', 'e'] rows=5 duplicates=0 missing=0
Flink→ClickHouse PASS attempts={'a': 1, 'b': 1, 'c': 2, 'd': 2, 'e': 2} FINAL='3\t3'
```

복구 실험의 장애 지점은 ClickHouse 쓰기 완료 후 다음 체크포인트 전이다. Flink 작업만 취소하고 보존된 체크포인트에서 새 작업을 제출했다. 전후 행 검사는 공유 볼륨의 새 Iceberg 카탈로그를 별도 프로세스에서 읽었다. R4의 세 장애 지점 시험과 처리 지연 측정은 별도다. [Flink 1.20 REST API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/rest_api/) · [Iceberg 1.9.2 Flink 문서](https://iceberg.apache.org/docs/1.9.2/flink/)

최종 Compose Flink 이미지는 Iceberg·Hadoop을 서비스 클래스패스에서 제공하므로 R0 JAR도 해당 라이브러리를 포함하지 않는다. 이전에 빌드한 독립 JAR은 이 이미지에서 Dropwizard 클래스 로더 충돌로 실패했다. 현재 POM으로 다시 패키징하고 `r0_9432a5573959`를 실행한 결과, Iceberg ID `a`–`e` 5건(중복·누락 0)과 ClickHouse `FINAL` 일치를 다시 확인했다.

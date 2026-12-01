# 로컬 실시간 경로 (v21, R0–R4)

REES46 재생기 → JSONL → Fluent Bit → Kafka 확인 응답 브리지 → Kafka → Flink → ClickHouse 및 Redis. Flink는 정형 이벤트를 Confluent Avro로 Kafka에 발행하고, 잘못된 이벤트의 원본 바이트와 사유를 Kafka 및 Iceberg DLQ에 남깁니다. 아래 절차는 R0–R4용입니다. Iceberg → Silver → ClickHouse 배치 확정(R5)은 이 범위에 포함하지 않습니다. 실제 Slack은 실행하지 않습니다.

## 실행 및 검증

저장소 루트에서 실행합니다. 기존 `compose.yaml`과 PostgreSQL은 사용하지 않습니다. 실험 전 가용 메모리, 맵핑 포트, Docker 리소스 한도를 확인하고 전용 프로젝트와 빈 로그 디렉터리를 선택합니다. 아래 `TMPDIR`은 사용자용 임시 경로를 뜻합니다. 호스트에 공개하는 포트는 모두 loopback입니다.

```sh
export PROJECT=elp-rt-local
export RT_LOG_DIR="$TMPDIR/$PROJECT-logs"
mkdir -p "$RT_LOG_DIR"

# Java 17, Maven 3.9.x. 산출물은 realtime/jvm/target에 생깁니다.
mvn -B -ntp -f realtime/jvm/pom.xml package

docker compose -p "$PROJECT" -f realtime/compose.yaml config -q
docker compose -p "$PROJECT" -f realtime/compose.yaml build jobmanager collector-ack
docker compose -p "$PROJECT" -f realtime/compose.yaml up -d
```

`/overview` (`127.0.0.1:28082`)에서 TaskManager와 1개 슬롯, `/subjects` (`127.0.0.1:28081`)에서 Registry 응답을 확인합니다. Flink과 Registry 포트는 `RT_FLINK_PORT`, `RT_REGISTRY_PORT`로 바꿀 수 있습니다. Kafka는 기본 `127.0.0.1:19094`입니다. Kafka 데이터, ClickHouse, 체크포인트와 DLQ는 별도 named volume에 보존됩니다.

```sh
# 원본 REES46 ZIP을 변경하지 않고 bounded JSONL 파일로 재생합니다.
PYTHONPATH=src python -m ingest.realtime_replay lake/raw/2019-Oct.csv.zip \
  "$RT_LOG_DIR/real-sample.jsonl" --limit 32 --speed 120 --duration 15

# 전용 시험 스택에 작업이 없는 상태에서, 두 검증기는 순서대로 실행합니다.
PYTHONPATH=src uv run --isolated --no-project --with confluent-kafka==2.10.1 \
  python realtime/verify_collector.py lake/raw/2019-Oct.csv.zip --project "$PROJECT" --abrupt
uv run --isolated --no-project --with confluent-kafka==2.10.1 --with fastavro==1.10.0 \
  python realtime/verify_stream.py --project "$PROJECT" \
  --source-jsonl "$RT_LOG_DIR/real-sample.jsonl" --include-open-windows
```

검증기는 전용 스택의 오프셋, 테스트용 토픽과 Registry 시험 버전을 남깁니다. 다른 작업이 Kafka에 쓰거나 Flink를 실행하는 스택에서 돌리지 않습니다. `--abrupt`는 이 스택의 확인 응답 서비스와 Fluent Bit만 중단·복구합니다. `--include-open-windows`는 워터마크가 아직 닫지 않은 창도 장애 복구 결과에 포함합니다. 기존 통합 검증기의 `--measure-latency`는 창 닫힘을 유도하는 역사적 대조 실험이며 첫 잠정값 지연 측정에는 적합하지 않습니다.

독립 프로브와 권한 오류 해결은 [R0 실험](../docs/realtime-r0.md), 수용 조건별 실측은 [R0–R4 검증 결과](../docs/realtime-r0-r4-verification.md)를 참조합니다.

### 첫 잠정값 지연 재측정

`elp-rt-latency-*` 전용 Compose 프로젝트를 사용합니다. 프로필마다 다른 데이터를 쓰지 않는 상태에서 **현재 Kafka raw 끝 오프셋**(`--start-offset`)과 새 `--group`으로 `RealtimeJob`을 제출하고, `RUNNING`을 확인한 후 한 프로필만 실행합니다. 기존 운영 작업을 복원하는 절차가 아닙니다.

```sh
uv run --no-project realtime/verify_latency.py --project "$PROJECT" \
  --profile sparse --samples 5 --poll-interval 0.25
```

`sparse`, `normal`, `burst`는 워터마크를 인위적으로 전진시키는 후속 이벤트를 넣지 않습니다. 스크립트는 실제 앱 로그 생성 시각, Kafka `LogAppendTime`, 네 마트에서 배치 전체를 포함한 리비전을 확인한 최초 ClickHouse 응답을 기록합니다. 조회 폴링과 배치 마지막 이벤트까지의 대기를 포함한 보수적 지연 추정입니다. 조회되지 않은 표본을 빼고 p95를 구하지 않습니다. 개별 Flink 출력 시각이나 Slack 지연은 이 도구로 측정하지 않습니다.

## 동작과 복구의 경계

- **수집:** Fluent Bit의 디스크 청크는 브리지가 Kafka 전달 확인을 모두 받은 뒤에만 완료됩니다. 재시도 시 중복 발행이 가능하며 정상화 전 Flink가 ID로 제거합니다. 원본 로그 파일은 유실 확인과 재처리를 위해 보존합니다.
- **이벤트 시간:** Kafka `LogAppendTime`을 수신 기준으로 씁니다. 원문 토픽은 파티션 1개에서 오프셋을 총순서로 사용하며, 정형 토픽의 키는 해시된 사용자 키입니다. 워터마크 30초, 허용 지연 2분, 체크포인트 기본 1분은 제안값입니다. 입력이 끊기면 새 이벤트 없이는 워터마크가 더 전진하지 않습니다. 허용 지연을 넘긴 이벤트는 잠정 마트를 바꾸지 않습니다.
- **조기 게시:** 네 마트는 입력을 기존 이벤트 시각 창에 집계하되 처리 시각 타이머로 변경된 잠정값을 먼저 게시합니다. 다음 이벤트가 오지 않아도 첫 잠정값이 보입니다. 타이머는 창·차원별로 여러 입력을 묶고, 이벤트 시각의 창 닫힘과 허용 지연 정책은 바꾸지 않습니다. Kafka 오프셋 기반 리비전으로 늦게 재시도한 쓰기가 더 최신 값을 덮지 않게 합니다.
- **Avro·DLQ:** `FULL` 호환성은 기본값 있는 필드 추가는 허용하고 필수 필드 삭제도 거부합니다. Kafka DLQ 조회는 `read_committed`로 합니다. 재처리 도구에는 수정한 원문을 `raw_b64`에 담은 DLQ JSONL을 넘깁니다. `event_id`를 유지하면 중복 재처리가 집계에 다시 반영되지 않습니다. 원본 식별자와 오류 원문이 포함될 수 있는 raw·DLQ를 외부로 공개하지 않습니다.
- **마트:** 네 ClickHouse `rt.*` 뷰는 `FINAL`로 리비전을 적용합니다. Redis 키 `rt:latest:<metric>` 또는 `rt:latest:<metric>:<base64url-dimension>`의 `row`는 최신 창·리비전만 캐시합니다. 캐시를 비운 경우 ClickHouse에서 차원별 마지막 행을 원본으로 복구하며, 재구축 도중에는 저장 로직과 동일한 원자적 창·리비전 비교를 사용해야 새 창을 덮어쓰지 않습니다.
- **작업:** 정상 실행을 처음 제출할 때 `docker exec --user 9999:9999 "${PROJECT}-jobmanager-1" flink run -d -c elp.realtime.RealtimeJob /jobs/target/realtime-0.1.0.jar`를 사용합니다. 이후 재제출은 동일한 Kafka 그룹/트랜잭션 접두사를 사용하고 보존한 체크포인트(`flink run -s <path> ...`)로 복원합니다. 새 그룹/빈 상태로 같은 Kafka 오프셋을 재실행하는 것은 정상 복구가 아닙니다. Iceberg 공유 경로에 파일을 만드는 CLI도 TaskManager와 동일한 UID를 사용합니다.
- **종료:** 실험이 끝나면 본인의 Compose 프로젝트만 `docker compose -p "$PROJECT" -f realtime/compose.yaml stop`으로 멈춥니다. 증거 볼륨은 지우지 않습니다.

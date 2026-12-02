# R5 격리 통합 검증: `batch_daily_close`

Kafka의 원문을 Flink가 Iceberg `bronze.shop_events`에 기록한다. 검증기는 보존 체크포인트 복원 전후의 원문과 ID를 대조한 뒤, 실제 Iceberg 읽기에서 얻은 정규화 이벤트만 날짜별로 내보낸다. R5 Airflow DAG는 지정한 로컬 디렉터리의 고정 입력으로 Parquet silver를 쓰고, 다시 읽은 행으로 확정값과 차이 보고서를 계산한다. 최종 ClickHouse 행과 차이 보고서는 Kafka 원문에서 따로 계산한 정답지와 대조한다. 검증기는 새 Parquet 파일에서 `event_id`를 직접 읽어 ID별 개수를 대조한다.

B5 인계의 `b5_refresh.py`에서 사용한 P5 `run_synthetic_refresh_once`를 그대로 재사용한다. B5 인계 해시를 검사하며, 잠금은 UTC 날짜별 silver 저장·읽기·확정 게시 전체를 보호한다. B5의 PostgreSQL 원천 추출/일별 합계 조정기 자체는 실시간의 원천이나 집계 정의와 다르므로 호출하지 않는다. 이 DAG는 로컬 검증 전용이다. 지속 실행 scheduler, 운영 bronze 스냅샷 전달, 공유 silver 게시, Slack/LLM은 실행하지 않는다.

## 재현

저장소 루트에서 빈 raw 토픽을 가진 전용 Compose 프로젝트와 새 증거 디렉터리를 사용한다. `realtime/README.md`의 JVM 빌드·스택 절차에 따라 잡 JAR를 준비한다. 공유 서비스 또는 기존 warehouse를 사용하지 않는다.

```bash
set -euo pipefail
scratch=$(mktemp -d "${TMPDIR:?}/r5-close.XXXXXXXX")
helper=src/generalization/source_v2/refresh_overlap.py
git show "3dee0c5:$helper" > "$scratch/refresh_overlap.py"
uv venv --python .venv/bin/python "$scratch/venv"
curl -fsS https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.13.txt \
  -o "$scratch/constraints-3.13.txt"
uv pip install --python "$scratch/venv/bin/python" \
  -c "$scratch/constraints-3.13.txt" apache-airflow==3.2.2
uv pip install --python "$scratch/venv/bin/python" \
  pyarrow==26.0.1 confluent-kafka==2.10.1 fastavro==1.10.0 redis==5.2.1
export AIRFLOW_HOME="$scratch/airflow"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
"$scratch/venv/bin/airflow" db migrate
export RT_LOG_DIR="$scratch/app"
mkdir "$RT_LOG_DIR"
project="elp-rt-r56-$(basename "$scratch" | tr '[:upper:]' '[:lower:]' | tr '.' '-')"
docker compose -p "$project" -f realtime/compose.yaml up -d kafka topics registry clickhouse redis jobmanager taskmanager
```

Flink `/overview`에서 실행 중인 작업 없이 슬롯 1개가 비었는지, Registry에 접속되는지 확인한 뒤 실행한다.

```bash
PYTHONPATH=src .venv/bin/python -B -m ingest.realtime_replay \
  lake/raw/2019-Oct.csv.zip "$scratch/real-sample.jsonl" \
  --limit 32 --speed 120 --duration 15
PYTHONPATH=src:tests "$scratch/venv/bin/python" -B realtime/verify_r5.py \
  --project "$project" --airflow "$scratch/venv/bin/airflow" \
  --airflow-home "$AIRFLOW_HOME" --b5-lock-helper "$scratch/refresh_overlap.py" \
  --source-jsonl "$scratch/real-sample.jsonl" \
  --verify-final-cache \
  --state-dir "$scratch/evidence"
# 검증 후 소유한 프로젝트만 중지한다. 볼륨과 증거는 보존한다.
docker compose -p "$project" -f realtime/compose.yaml stop
```

통과 기준은 `AC-B14 PASS`, `AC-R08 PASS`와 `*.first.airflow.log`·`*.retry.airflow.log`의 작업 성공이다. 재실행 전후 silver Parquet, ClickHouse 확정행, 차이 보고서가 같아야 한다.

`--verify-final-cache`는 소유한 loopback Redis에 한해 ClickHouse 확정행을 게시한다. 한 키의 최신 창이 우선하고, 같은 창에는 더 높은 확정 리비전이 우선한다. `R5 Redis final PASS`와 `*.older-retry.airflow.log`로 잠정값 교체 및 이전 날짜 재실행의 비역행을 함께 확인한다.

초기 격리 실행에서 두 날짜의 silver는 15행과 6행(누락·중복 0), 최종 ClickHouse는 5행과 10행이었다. 잠정값과의 차이 5건과 3건은 독립 정답지의 `late` ID와 일치했고, 날짜별 재실행에서도 저장 결과가 바뀌지 않았다.

v21.7 재검증에서는 `ingest.realtime_replay`로 보존 REES46 ZIP에서 추출한 32줄을 `--source-jsonl`로 혼합했다. 1분 `late`·5분 `accepted`가 동시에 성립하는 입력을 포함했다. 체크포인트 복원 후 bronze 원문과 ID가 같았고, 실제 silver는 날짜별 47행과 6행(누락·중복 0)이었다. ClickHouse의 확정값 6행과 10행, 창별 `late` 차이 5건과 2건이 독립 정답지와 일치했으며, 모든 날짜의 재실행이 원래 결과를 유지했다.

Redis 동기화를 켠 재시험에서도 같은 silver·확정값·차이 보고서를 얻었다. 실제 Redis에서 같은 창의 잠정행 5개가 확정행으로 교체됐으며, 후속 날짜를 확정한 뒤 이전 날짜의 DAG를 다시 실행해도 최신 캐시 값이 바뀌지 않았다.

## 정본 B5 DAG 연결 후보 (v21.9)

`dags/batch_daily_close.py`의 기존 자정 UTC 배치 작업은 그대로 둔다. 격리 실행에 `ELP_R5_CLOSE_ROOT`를 지정하면 B5 조정이 성공한 뒤 센서가 D+1 01:00 UTC까지 기다리고 `close_realtime_day`가 해당 UTC 날짜의 동결된 bronze 내보내기를 처리한다. 설정하지 않으면 기존 DAG의 태스크와 스케줄은 바뀌지 않는다.

이 연결은 전용 상태 디렉터리와 loopback ClickHouse를 쓰는 개발 후보이다. 센서·태스크 의존성 및 날짜 분기는 실제 Airflow 라이브러리로 검사했고, `airflow tasks test`로 새 후속 태스크 단독 실행이 기존 실원본 검증의 동결 입력과 ClickHouse에서 성공함을 확인했다. 위의 별도 격리 DAG는 Flink 실원본, 물리 silver, ClickHouse, Redis를 검증하지만, 정본 B5와 동일 실행에서 운영 Iceberg 스냅샷을 자동 전달하거나 실제 스케줄러로 확정·캐시를 게시했다는 증거는 아니다. 운영 배포 및 기획 최종 통과는 별개다.

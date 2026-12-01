# 명령·화면·리포트 (원문 5장)

> v17 분리본. 기획서 v16.1(`docs/history/plan-v16.1.md`) 201~249행을 **문구 그대로** 옮겼다. 본문의 장·절 번호(예: 9.4)는 원문 번호이며, 위치는 `docs/plan.md`의 문서 지도를 본다.

## 5. 화면 및 상호작용

명령·화면 이름은 제안이다.

### 5.1 명령줄
| 명령 (제안) | 동작 |
|---|---|
| `make up PROFILE=db\|batch\|stream\|orchestration\|bi` / `make down` / `make status` | 단계별 서비스 실행·종료·자원 상태 |
| `python -m ingest --month 2019-10` | 수집·기록 |
| `spark-submit jobs/split_month.py --month 2019-10` | 월 파일 → 날짜별 bronze, source_event_id 부여 |
| `spark-submit jobs/inject_faults.py --date ... --seed 42 --faults default` | 결함 주입 사본 + manifest 생성(9.1) |
| `spark-submit jobs/clean_silver.py --date ...` | 정제·세션 귀속 |
| `python -m replay --date 2019-10-05 --mode interval --speed 10 --faults late:2%,dup:1%` / `--mode rate --rate 2000/s --duration 20m` | 스트리밍 재생, 모드는 4.3 (수치는 예시) |
| `python -m chaos --point after_sink_commit` | 지정 지점 장애 주입(9.4) |
| `dbt build --target local` / `--target gcp` | 마트 빌드·테스트 |
| `make bench RANGES=1d,7d,1m` | 처리 기간별 성능 측정 |
| `terraform -chdir=infra/bootstrap apply` / `infra/envs/dev plan·apply·destroy` | 클라우드 자원 관리 |

### 5.2 운영 화면
| 화면 | 확인 내용 |
|---|---|
| Airflow UI | DAG 실행 이력, 실패 태스크, backfill 진행, 게시 여부 |
| Spark UI | 단계별 시간, 셔플 크기, 파티션 수, 스트리밍 마이크로배치 지연 |
| Kafka (CLI 또는 경량 UI) | 토픽 메시지 수, 소비 지연 |
| 로컬 디렉터리(`du`, 파일 목록 스크립트) / GCS 콘솔 | 계층별 용량, 파일 수 |
| dbt docs | 모델 계보, 컬럼 정의, 테스트 |

### 5.3 리포트
- **품질 리포트**: 계층별 행 수 변화, 사유별 격리·플래그 건수, 결측률, 결함 유형별 정밀도·재현율.
- **결함 주입 평가 리포트**: 결함 유형별 정밀도·재현율, 정상 행 오격리율(10.9).
- **성능 리포트**: 측정 조건을 포함한 처리 기간별 처리 시간·메모리·디스크(9.2).
- **스트리밍 리포트**: 전송 건 분류표(9.4), 장애 주입 지점별 복구 결과.
- **분석 보고서**: 10장 흐름에 따른 결과와 인사이트 카드.

### 5.4 대시보드 (Metabase 제안)
| 페이지 | 대상 | 데이터 범위 |
|---|---|---|
| 1. 비즈니스 개요 | 운영팀 | real |
| 2. 퍼널·장바구니 이탈 | 운영팀 | real |
| 3. 카테고리·브랜드·가격대 | 상품 담당 | real |
| 4. 고객 재구매·코호트·RFM | 운영팀 | real |
| 5. 실시간 모니터링 | 엔지니어 | replay (명시) |
| 6. 데이터 품질·파이프라인 상태 | 엔지니어 | 운영 메타데이터 |
| 7. 성능·비용 | 엔지니어 | 측정 결과 |

비즈니스 페이지(1~4)는 real 마트만 연결한다.

---

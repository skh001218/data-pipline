# 데이터 모델링과 DW 설계 (원문 6장)

> v17 분리본. 기획서 v16.1(`docs/history/plan-v16.1.md`) 250~437행을 **문구 그대로** 옮겼다. 본문의 장·절 번호(예: 9.4)는 원문 번호이며, 위치는 `docs/plan.md`의 문서 지도를 본다.

## 6. 데이터 모델링과 DW 설계

### 6.1 이벤트 식별자 (H1 반영)
- **원본 레코드 번호**: 월 압축 CSV를 단일 Python 스트리밍 리더(gzip 또는 zip + csv 모듈, 압축 해제 파일을 디스크에 따로 만들지 않음)로 처음부터 끝까지 한 번 읽으며, 헤더를 제외한 **논리 CSV 레코드 번호**(1부터, 따옴표 안 줄바꿈이 있어도 레코드 단위)를 부여해 중간 Parquet 조각으로 쓴다. 이후 Spark는 이 조각을 읽는다. 분산 읽기에서 행 번호를 만들지 않는다.
- **압축 형식 계약 (v9)**: ZIP64를 지원해야 한다(10월 멤버 비압축 약 5.67GB). 날짜별 결과는 CRC 확인이 끝날 때까지 staging에만 두고 게시하지 않는다. 멤버 메타데이터 크기·실제 읽은 비압축 바이트·출력량·가용 디스크에 상한 점검을 두고 초과 시 미게시 실패한다(상한은 실제 월 규모로 정함). 허용 형식은 `.csv.gz`(gzip 단일 스트림)와 `.zip`(**멤버 정확히 1개**, 이름이 디렉터리 구분자·`..` 없는 `*.csv`, 암호화 없음)이다. 원본은 받은 바이트 그대로 raw에 보존하고 재압축하지 않는다. ZIP은 멤버를 스트리밍으로 끝까지 읽어 CRC 검증까지 성공해야 하며, 멤버가 0개·2개 이상·경로 포함·CRC 불일치·읽기 도중 종료면 그 입력 전체를 실패시키고 아무것도 게시하지 않는다. 다운로드 기록에 컨테이너 형식, 멤버 이름, 멤버 압축 해제 크기, 멤버 CRC를 남긴다.
- `source_file_id` = 자체 계산한 원본 파일 SHA-256(**raw에 보존한 압축 컨테이너 바이트 전체** 기준. ZIP이면 .zip 파일, gzip이면 .gz 파일. 내부 CSV 기준이 아님). 직렬화는 `sha256(utf8(f"{source_file_id}:{source_record_no}"))` 소문자 hex 64자. `source_event_id` = `hash(source_file_id, source_record_no)`. 같은 파일을 다시 수집해도 같은 값이 나온다. 해시가 다른 파일이 들어오면 별도 버전으로 기록하고 재적재 여부를 사람이 결정한다.
- 결함 주입 사본과 재생 메시지는 **원본의 `source_event_id`를 그대로 쓴다.** 새 이벤트를 만들지 않으므로 별도 합성 ID가 필요 없다. 결함 사본은 `fault_batch_id`(9.1)로, 재생은 실행 세대(9.4)로 구분한다. 한 실행 세대에서 같은 원본 구간을 두 번 재생하지 않는다.
- 결함 사본·재생에 주입한 **의도적 중복(재전송)** 은 같은 ID를 유지한다. ID 기준 중복 제거는 주입 중복만 제거하고, 내용이 같은 별개 이벤트는 보존한다.
- 내용이 완전히 같은 원본 행은 삭제하지 않고 `quality_flags`에 `content_duplicate_suspect`를 남긴다(10.6 민감도 분석).
- **스트리밍 수신 레코드 키**는 이벤트 ID와 별도로 Kafka `(topic, partition, offset)`를 쓴다(9.4).

### 6.1a bronze 날짜 분할 계약 (v11, 1단계)
분할은 원본 값을 바꾸지 않고, 날짜 판정용 `event_date`(UTC)만 파생한다. 값 정제·관측 기간 밖 처리는 silver(7.1)에서 한다.

**판정 순서** (먼저 걸린 것 하나만 적용)
1. **입력 전체 실패**(아무것도 게시하지 않음): 압축 계약 위반(6.1), 레코드 경계를 확정할 수 없는 CSV 구조 파손, 헤더가 원본 9개 열 이름·순서(`event_time, event_type, product_id, category_id, category_code, brand, price, user_id, user_session`)와 다름.
2. `column_count_mismatch`: 레코드의 필드 수가 9가 아님.
3. `event_time_missing`: `event_time`이 빈 문자열.
4. `event_time_unparseable`: `event_time`이 정확히 `YYYY-MM-DD HH:MM:SS UTC`(ASCII 숫자만, `re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} UTC")`)가 아니거나, 형식은 맞지만 실제 달력·시각이 아님(예: 2019-02-30, 25:00:00). 앞뒤 공백도 실패로 본다(원본을 다듬지 않음).
5. 나머지 → `bronze_real`의 `event_date=<UTC 날짜>` 파티션. 그 달 밖의 날짜도 그대로 해당 날짜 파티션에 둔다.

**격리 출력** `quarantine_bronze_split`, 파티션 `source_file_id=<hex64>`. 행마다 `source_file_id`, `source_record_no`, `source_event_id`, 원본 필드 문자열 목록(필드 수 그대로), `field_count`, `reason_code`, `detected_stage='bronze_split'`, `run_id`를 둔다. 같은 파일 재처리는 같은 파티션의 새 버전이다.

**출력 물리 스키마 (v13, Parquet)**
| 데이터셋 | 열 | 타입 | 규칙 |
|---|---|---|---|
| `bronze_real` | `event_time, event_type, product_id, category_id, category_code, brand, price, user_id, user_session` | string, null 불가 | 원본 문자열 그대로. 빈 값은 빈 문자열 `""`로 두고 null로 바꾸지 않는다(빈 값→결측 해석은 silver) |
| | `source_file_id` | string, null 불가 | 소문자 hex 64자 |
| | `source_record_no` | int64, null 불가 | 1부터 |
| | `source_event_id` | string, null 불가 | 소문자 hex 64자 |
| | `event_date` | **date32(Parquet DATE)**, null 불가 | `event_time`에서 파생한 UTC 날짜. 행의 값은 파티션 이름 `event_date=YYYY-MM-DD`와 같아야 한다(시험) |
| `quarantine_bronze_split` | `source_file_id`, `source_record_no`, `source_event_id` | 위와 같음 | |
| | `raw_fields` | list\<string\>, 목록·원소 null 불가 | 원본 필드 문자열을 필드 수 그대로 |
| | `field_count` | int64, null 불가 | `len(raw_fields)`와 같아야 한다(시험) |
| | `reason_code`, `detected_stage`, `run_id` | string, null 불가 | `reason_code`는 6.1a 판정 순서의 세 값 중 하나, `detected_stage='bronze_split'` |
열 이름·순서·타입은 고정하고, 쓰기 전 스키마 일치를 검사한다. 원본 9열을 string으로 두는 이유는 bronze에서 값 변환을 하지 않기 위해서다(타입 변환은 silver).

**게시와 활성 run 스냅샷 (v12)**
분할 결과는 날짜 파티션 여러 개라 한 번에 원자적으로 게시할 수 없다. 그래서 후속 단계가 읽는 단위를 "파티션 포인터"가 아니라 **원본 파일별 활성 run 스냅샷**으로 둔다.
- **run manifest (불변)**: 한 분할 run이 만든 정확한 결과 목록. `run_id`, `source_file_id`, 파티션별(`bronze_real`의 날짜, `quarantine_bronze_split`) `dataset·partition·version`과 파일 목록·행 수·sha256, 격리 행 수, 원본 레코드 수, 합계 검증 결과. 한 번 쓰면 바꾸지 않는다(이미 있으면 쓰기 실패).
- **활성 포인터**: `source_file_id`마다 하나. 지금 후속 단계가 쓸 run manifest를 가리킨다. 임시 파일 작성 → flush·fsync → rename으로 교체한다. 이전 run manifest는 이력이며 후속 단계에 합산하지 않는다.
- 두 메타데이터는 `lake_io`의 예약 메타데이터 API로만 읽고 쓴다(호출자가 파일을 직접 쓰지 않음). 쓰기는 `real` 정책의 분할 실행만 가능하고, `maintenance` 정책은 이를 만들거나 바꾸지 못한다. `run_id`는 재사용하지 않는다.
- **읽기**: `bronze_real`·`quarantine_bronze_split`의 후속 독자는 파티션 포인터(`reading()`)로 읽지 않고, 활성 포인터 → run manifest → 그 안의 **정확한 버전을 지정해 pin**한 뒤, 활성 포인터가 그대로인지 다시 확인한다(바뀌었으면 pin을 풀고 다시 시도). 그래서 새 run이 일부 파티션만 바꾸고 중단돼도 독자는 직전 활성 run만 읽는다. 새 run 결과에서 어떤 날짜가 0건이면 그 날짜는 새 run manifest에 없으므로 이전 결과가 섞이지 않는다.
- **정리 보호**: cleanup은 (파티션 잠금 아래에서) 현재 파티션 포인터와 모든 활성 포인터가 가리키는 run manifest의 버전 → pin 순으로 읽어 보호한다(조회 실패 시 동작은 아래 "후보 보호"). 기존 보호(현재 포인터, 보존 기간 내 직전 버전, pin, tombstone)는 그대로다. 활성 포인터는 이전 run으로 되돌아가지 않으므로 8.5의 pin 재확인 논증이 그대로 성립한다.

**실행 직렬화와 날짜 소유 규칙 (1단계)**
- 모든 bronze 분할 run은 공유 PostgreSQL advisory lock(`bronze_split`, 전용 autocommit 연결)을 잡는다. 잠금 범위는 **최종 소유권 검사 → 모든 파티션 게시 → run manifest 기록 → 활성 포인터 교체**까지다. 파티션 잠금은 아래 "후보 보호"대로 첫 게시 전에 전부 잡고 활성화까지 유지하며, 획득 순서는 항상 `bronze_split` → 파티션 잠금(사전순)이다. DAG 동시 실행 제한만으로 직렬화했다고 보지 않는다.
- 입력 전체 검사(CRC·구조·헤더·**원본 레코드 수 = bronze 행 수 + 격리 행 수**·`source_event_id` 고유) 통과 전에는 아무것도 게시하지 않는다.
- 소유권 판정은 **다른 source_file_id의 활성 run manifest**에 같은 날짜가 있는지로 한다(파티션 manifest에도 `source_file_id`를 기록하지만 판정 근거는 활성 run). 하나라도 겹치면 잠금 안에서, 게시 시작 전에 실패하고 충돌 목록을 남긴다. 그래서 충돌한 run은 어떤 날짜도 게시하지 않는다.
- 같은 source_file_id 재처리는 새 run으로 전부 다시 게시하고, 모두 끝난 뒤에만 활성 포인터를 바꾼다. 활성 포인터 교체를 시도하기 전에 중단된 경우 이전 활성 run을 유지한다. 교체 시도 이후의 오류는 아래 "오류 후 결과 판정" 3분류를 따르며, 오류만으로 이전 run 유지나 롤백을 단정하지 않는다(v14).
- 여러 원본 파일이 같은 날짜를 나눠 갖는 정식 규칙(파일별 파티션 또는 병합 게시)은 **두 번째 달을 처리하기 전**(3단계 backfill 착수 전) 1단계 프로파일링의 월 경계 실측을 근거로 정한다.

**후보 보호 (v14)** — 게시한 새 후보가 활성화 전에 cleanup으로 지워지지 않게 한다. 새 영속 보호 레지스트리 대신 기존 파티션 잠금을 활성화 완료까지 유지한다(잠금 보유가 길어지고 실패 후보 회수가 늦어질 수 있음, PostgreSQL 세션 잠금은 완전한 fencing이 아님). 세부 근거: `docs/stage1/candidate-protection-contract-v2.md`.
- **정상 경로**: ① 입력 context 정상 종료와 최종 출력 검증 완료(아직 미게시) → ② `bronze_split` 획득, 다른 원본의 활성 run 기준 날짜 소유권 최종 검사 → ③ manifest에 들어갈 모든 출력 파티션 잠금을 중복 제거한 `(dataset, partition)` 사전순으로 **첫 게시 전에 전부** 획득(빈 출력은 파티션 잠금 없이 전역 잠금 아래 빈 manifest로 활성화) → ④ 모든 잠금을 유지한 채 게시하고 불변 run manifest 기록, 활성화 직전에 전역·전체 파티션 잠금의 실제 보유를 재확인(상실 관측 시 재획득해 이어가지 않음) → ⑤ 활성 포인터 원자 교체 후, 결과 판정을 거쳐 잠금을 역순 정리.
- **획득·해제 실패**: `LockBusyError`뿐 아니라 진입 중 SQL·연결 오류도 획득 실패다. 실패 객체의 전용 연결과 이미 잡은 잠금을 전부 정리하고, 해제 하나가 실패해도 나머지 정리를 계속한다. 원래 업무 예외를 주원인으로 보존하고, 함께 발생한 정리 오류도 별도로 기록한다. 획득 실패 시 아무것도 게시하지 않는다. 업무용 외부 연결은 닫지 않는다.
- **cleanup fail-closed**: 활성 포인터 열거 실패, 참조 manifest 누락·손상, `source_file_id`·`run_id` 등 참조 identity 불일치, 현재 포인터·pin 조회 오류가 있으면 "참조 없음"으로 보지 않는다. 보호 집합을 완성하기 전에는 tombstone 생성·버전 삭제를 하나도 하지 않고 그 cleanup을 실패시킨다. 정상적인 빈 활성 목록과 조회 오류를 구분한다. 활성 run 보호는 필수이며 현재 포인터 보호로 대체하지 않는다.
- **실패 후보**: 잠금이 풀린 뒤 현재 포인터가 가리키는 후보는 기존 규칙으로 남고, 포인터에 연결되지 않은 이동 완료 버전은 기존 cleanup 대상이 될 수 있다. 실패 run은 재개·재활성화하지 않는다. **미활성화 확정이고 중단 사유(공간 부족 등)가 해소된 경우에만** 새 `run_id`로 재실행한다.
- **자원 검사(두 가지를 분리)**
  - *이번 run 출력 상한*: 이 `run_id`의 모든 staging 산출물(중간 Parquet 포함)과 게시되어 version으로 이동한 산출물의 일반 파일 크기 합. 예약 메타데이터·raw·spill·다른 run 산출물은 제외. 귀속 기준은 run_id. 이동은 같은 파일시스템 rename만 허용(복사 게시 금지), 각 `(dataset, partition, run_id)`는 staging 또는 version 한 곳에서만 합산하며 양쪽 공존·예상 산출물 누락·탐색 오류·심볼릭 링크·특수 파일은 실패.
  - *가용 공간 하한*: staging·version이 위치한 `backend.data`(compose의 `/lake/data` 마운트) 파일시스템의 실제 free bytes. lake 루트가 아니라 data 파일시스템을 잰다(`/lake`와 `/lake/data`는 다른 파일시스템일 수 있음). spill도 이 파일시스템을 쓴다. raw 등 다른 경로의 점유량은 같은 파일시스템에 있을 때만 이 값에 반영된다. 다른 run의 실패 후보는 실제 점유를 통해서만 반영된다(출력 상한에 더하지 않음).
  - 측정 직렬화: 출력 작성 중에는 해당 run의 단일 writer 또는 쓰기가 멈춘 배치 완료 경계에서만 검사한다. 게시 중에는 대상 잠금을 보유한 오케스트레이터가 이동과 측정을 직렬화하며, 측정 중 같은 run의 동시 쓰기·이동을 금지한다(파티션 잠금만으로는 같은 run 내부의 병렬 쓰기·측정이 직렬화되지 않음).
  - 검사 시점: 실행 시작 전, 각 중간·최종 출력 배치 기록 후, 첫 게시 전, 각 파티션 게시 후, 활성화 직전. 초과·미만이면 중단(자동 재시도·강제 삭제·포인터 되돌리기 없음). 값은 호출자가 명시하고 운영값은 실측 후 정한다. 공간 예약이 아니므로 ENOSPC 가능성은 남는다.
- **오류 후 결과 판정**: *활성화 확인*(교체 성공을 직접 확인했거나 재조회한 활성 포인터가 이 run) / *미활성화 확정*(교체 시도 전 중단이 확인되고 run_id를 다른 실행이 쓸 수 없음) / *판정 불명*(교체 시도 후 성공 확인이 없고 재조회 실패 또는 다른 run을 가리킴). 성공 의미는 활성화 확인에만 준다. 활성화 확인 뒤의 정리·응답 오류는 기록만 하고 롤백하지 않는다. 불변 manifest 존재는 활성화 증거가 아니다. 판정 불명이면 자동 재게시·자동 새 run·이전 run 복귀를 금지하고 진단 근거와 run_id를 남겨 사람이 판단한다.

**필수 시험**: 파티션 하나를 게시한 뒤 중단해도 후속 독자는 직전 활성 run만 읽는다 / 그 상황에서 cleanup이 겹쳐도 활성 run과 pin된 파일이 남는다 / 서로 다른 파일의 두 run이 같은 날짜를 겨냥하면 하나만 성공하고 실패한 쪽은 어떤 날짜도 게시하지 않는다 / 같은 파일 재처리에서 날짜가 0건이 되면 이전 결과가 읽히지 않는다 / maintenance 정책이 run manifest·활성 포인터를 바꾸지 못한다 / 시각 형식 음성 시험(앞뒤 공백, 개행, 비ASCII 숫자, 없는 날짜·시각).

**분할 실행 관리 (v15)** — 저장 API(`lake_io` run manifest·활성 포인터)는 정책·형식·identity·집계·불변 기록과 **기존 manifest 재기록 거부**만 강제한다. 아래 실행 생애주기와 활성화 진입 조건은 분할 오케스트레이터(월 단위 진입점)가 강제한다. `real` 정책이라는 사실만으로 실제 분할 실행 자격이 입증되지 않는다.
- **run 예약(claim)**: 오케스트레이터는 그 run의 **첫 staging 쓰기 전에** 예약 메타데이터 `_manifests/_claims/<run_id>.json`을 배타 생성(같은 디렉터리 임시 파일 → fsync → hard link 설치, 이미 있으면 실패)하고 디렉터리를 fsync한다. 내용: `run_id`, `source_file_id`, `claim_token`(실행마다 새로 만든 128비트 이상 난수, 소문자 hex), 생성 시각(UTC), 코드 버전. 예약 쓰기는 run manifest와 같은 정책(real 분할 실행만, maintenance·fault_test 거부)을 따른다.
- **run ID 재사용 거부**: 예약이 이미 있거나 같은 `run_id`의 manifest가 있으면 그 run_id로 실행하지 않는다(예약 쓰기 예외 후 파일 존재 여부를 모르면 재조회하고, 존재하면 재사용으로 본다). 예약은 지우거나 덮어쓰지 않는다. run_id 생성 방식(무작위·시각 기반 등)은 자유지만 **생성 방식만으로 재사용 거부를 통과 처리하지 않는다** — 근거는 예약의 배타 생성이다.
- **실행 자격**: 활성화는 **예약을 만든 그 실행 객체**만 할 수 있다. 실행 객체는 예약 성공 시 만든 `claim_token`을 메모리에 보관하고(토큰은 실행 중 메모리와 예약 파일에만 두며 로그·보고서에 노출하지 않는다), 활성화 직전에 예약 파일을 다시 읽어 `run_id`·`source_file_id`·`claim_token`이 일치하는지 확인한다. 토큰은 같은 권한의 다른 프로세스에 대한 보안 인증 수단이 아니라 실행 혼동 방지 장치다.
- **되돌릴 수 없는 종료 상태**: 실행 객체의 상태는 `claimed → running → (activation_attempted) → finished`로만 진행한다. 예약 이후 어떤 단계에서든 실패·예외·중단·잠금 상실을 관측하면 즉시 `aborted`로 바꾸고 **활성화 권한을 영구 폐기**한다. `aborted`·`finished`에서 다른 상태로 돌아가지 않으며, 같은 프로세스에서 예외를 잡은 뒤에도 그 run으로 게시·활성화를 다시 시도할 수 없다. 예약 파일에서 토큰을 다시 읽어 새 실행 객체에 자격을 복원하는 것을 금지한다(재개 없음, 새 run_id로 재실행). 프로세스가 끝나면 실행 객체도 사라지므로 이전 run은 활성화할 수 없다.
- **활성화 진입 조건**(모두 참일 때만 활성 포인터 교체를 시도): ① 실행 자격 확인 ② 입력 전체 검증(CRC·CSV·행 수·ID 고유) 통과 ③ 분할 게이트(원본 레코드 = bronze + 격리) 통과 ④ manifest의 모든 파티션 게시 완료와 불변 manifest 기록·재조회 일치 ⑤ 후보 보호의 활성화 직전 잠금 보유 재확인 ⑥ 자원 검사의 활성화 직전 시점 통과 ⑦ 활성 포인터의 현재 값이 **기준값**과 같음. 기준값은 예약 직후·첫 입력 읽기 전에 그 `source_file_id`의 활성 포인터를 한 번 읽어 고정한다(낙관적 기준값, 없으면 "없음"). 준비·게시 중 다른 run이 활성화되어 값이 바뀌었으면 이번 실행을 거부하며(`aborted`), 기준값을 갱신해 같은 run을 계속하지 않는다. ⑦은 ⑤의 잠금 보유 확인을 대체하지 않으며 CAS·완전한 fencing이 아니다. 하나라도 거짓이면 교체를 시도하지 않으며 결과는 "미활성화 확정"이다.
- **기록 예외의 해석**: 예약·manifest·포인터 쓰기에서 설치 후 fsync 등이 실패하면 이미 기록됐을 수 있다. 쓰기 예외만으로 미기록을 단정하지 않고 재조회 결과로 판정한다(포인터는 "오류 후 결과 판정" 3분류).
- **측정 API 정식 의존성**: 자원 검사의 run 출력 상한·가용 공간 하한은 `lake_io.run_budget`의 `measure_run_outputs`·`check_run_budget`(Veri 승인, PR #5)을 사용한다. 같은 목적의 다른 측정 모듈을 따로 두지 않는다. 기능을 늘릴 때는 이 모듈의 변경으로 검토한다.

**분할 실행 관리 필수 시험 (v15)**
11. 같은 run_id 예약 두 번(순차·동시, 배리어) → 정확히 하나만 성공, 나머지는 staging 쓰기 0건
12. 예약 없이 staging 쓰기·manifest 기록·활성화 시도 → 오케스트레이터가 거부
13. 예약 설치 후 fsync 오류 주입 → 재조회로 존재 확인, 그 run_id 재사용 거부
14. **첫 포인터 교체 시도 전** 프로세스 강제 종료 후 같은 run을 새 프로세스에서 활성화 시도(토큰 없음·다른 토큰·예약 파일에서 토큰 복원) → 거부, 이전 활성 run 유지. **교체 시도 이후** 강제 종료는 재조회와 "오류 후 결과 판정" 3분류를 따르며, 재개·재활성화·자동 롤백 없음을 확인
14a. 같은 프로세스에서 게시 중 예외를 잡은 뒤 그 run으로 게시·활성화를 다시 시도 → `aborted` 상태로 거부, 교체 시도 0건
15. 진입 조건 ①~⑦ 각각 하나만 거짓으로 만들기 → 교체 시도 0건, "미활성화 확정"
16. 기준값 고정 뒤 준비·게시 중 다른 run 활성화(⑦) → 이번 실행 `aborted`, 기준값 갱신 후 계속 진행 없음, 두 run의 버전 모두 보호 규칙 준수. 예약 직후 기준값을 읽기 전에 활성화된 run은 정상 기준값으로 취급
17. maintenance·fault_test 정책으로 예약 쓰기 → 거부
18. 정식 측정 API가 `run_budget`임을 확인(오케스트레이터가 다른 측정 모듈을 import하지 않음)

**후보 보호 필수 시험 (v14)** — 실제 PostgreSQL 잠금·파일 저장소·cleanup을 쓰고, 경합 시점은 이벤트·배리어·준비 신호로 맞춘다(sleep 추정 금지).
1. 다중 잠금 일부 획득 후 busy·SQL·연결 오류 → 미게시, 전용 연결·기획득 잠금 전부 정리
2. 해제 하나 실패 → 나머지 정리 완료, 원래 예외 보존
3. 버전 이동 직후·파티션 게시 사이 cleanup 경합 → 활성화 전 후보 삭제 없음, 활성화 후 정확한 버전 읽기
4. 전역 잠금만 상실·앞선 파티션 잠금 상실 → 관측 후 활성화 거부, 재획득 재개 없음
5. 게시 중 강제 종료 → 이전 활성 run 읽기 유지, 새 run 성공 뒤 후보 회수는 활성 run·pin 보호 준수
6. 활성화 성공 후 응답·해제 오류 → 활성화 확인 유지, 롤백 없음
7. 교체 결과 미확인 + 재조회 실패/다른 run 활성 → 판정 불명, 자동 재게시 차단, manifest만 존재해도 성공 판정 금지
8. 재처리 날짜 소멸·빈 출력·소유권 충돌·maintenance 거부, 실패 후보 잔존 중 공간 부족
9. 활성 포인터 열거 오류·참조 manifest 누락/손상·identity 불일치·pin 조회 오류 각각 주입 → tombstone·삭제 0건, 조회 순서(현재 포인터·활성 참조 → pin) 검증
10. staging→version 이동 전후 출력 합계 동일, 중간 산출물 포함, 다른 run 실패 후보는 출력 상한에서 제외되고 data 파일시스템 가용 공간에는 반영, 공존·누락·탐색 오류 거부, 경계값과 각 검사 시점, lake 루트와 data가 다른 파일시스템일 때 data 쪽을 측정 대상으로 고르는지

차단 기준: 후보 조기 삭제, 활성 버전 손실, 잠금 누수, 중단 후 자동 활성화, run_id 재사용, 실행 자격 없는 활성화, 불명 결과를 실패로 확정하거나 자동 재게시하는 경우가 재현되면 게시 연결 승인을 멈춘다. 잠금 유지 비용·처리 성능은 별도 실측이다.

### 6.2 상품 차원과 SCD2 (H2 반영)
REES46에는 상품 마스터 변경 이력이 없으므로 real 분석과 SCD2 학습을 분리한다.

| 테이블 | 성격 | 용도 |
|---|---|---|
| `dim_product` | product_id 그레인의 **현재 상태(Type 1)**: 최근 관측 비결측 brand·category_id, first_seen, last_seen, 관측 다양성 지표(서로 다른 brand·category 수) | real 분석용 |
| `dim_product_attr_combo` | (product_id, brand, category_id) **관측 속성 조합** 그레인. 대리 키 `attr_combo_sk` | real 분석용. 팩트는 이벤트에서 관측한 조합을 이 키로 **직접** 연결하므로 시점 조인이 필요 없다 |
| `ops.product_attr_runs` | 이벤트 시각 순서로 본 **연속 관측 구간**(A→B→A는 구간 3개) | 프로파일링 보고용. 업무상 유효 기간으로 해석하지 않으며 조인에 쓰지 않는다 |
| `lab.dim_product_scd2` | **연습용 합성 상품 마스터 fixture**로 만든 SCD Type 2 | DW 개념(SCD2, 시점 조인) 학습용. real 마트에 연결하지 않음 |

- 1단계 프로파일링: product_id별 brand·category_id 변동 수, 같은 시각 상충 값, 결측 ↔ 값 전환을 측정하고 결과를 보고한다.
- **SCD2 fixture 실습 범위**
  1. 소수 상품의 날짜별 **전체 스냅샷** 파일(가격·브랜드·카테고리 변경, 삭제·재등장 포함). 각 파일에 스냅샷 시각 `snapshot_ts`, 각 행에 원천 변경 시각 `updated_at`.
     - **삭제 표현**(V3-M5): 이전 스냅샷에 있던 상품이 다음 스냅샷에 없으면 그 `snapshot_ts`를 시각으로 하는 **tombstone 행**(`is_deleted = true`)을 만든다. 재등장하면 새 버전을 연다.
     - 연속 스냅샷에서 값이 바뀌지 않은 행은 버전을 만들지 않는다(중복 제거).
     - **현재 행 규칙**: 삭제되지 않은 상품은 `valid_to IS NULL`이고 `is_deleted = false`인 행이 정확히 1개. 삭제된 상품은 그런 행이 0개이고 마지막 버전이 tombstone.
     - **시점 조인 규칙**: 이벤트 시각이 tombstone 구간에 들어가면 `product_state = deleted`로 매칭한다. fixture 테스트는 이 경우를 의도적으로 1건 이상 포함한다.
  2. **방법 A — dbt snapshot(timestamp 전략)**: 스냅샷 파일을 날짜 순서대로 하나씩 반영하며 실행한다. 이 방법은 **순서대로 들어오는 변경만** 다룬다. [3]
  3. **방법 B — 전체 이력 재구축**: 모든 스냅샷에서 변경 행과 tombstone 행을 만든 뒤 시각 순으로 정렬하고 창 함수(`LEAD`)로 `[valid_from, valid_to)`를 다시 만드는 SQL 모델.
  4. **늦게 도착한 과거 변경**은 방법 A로 보정하지 않는다(범위 밖으로 명시). 방법 B로 재구축하고, 방법 A 결과와의 차이를 학습 기록으로 남긴다.
  5. 같은 product_id·같은 `updated_at` 충돌은 fixture 생성 규칙에서 금지하고 테스트로 검출한다.
- 시점 조인 연습: 연습용 합성 이벤트 fixture와 `lab.dim_product_scd2`를 이벤트 시각으로 조인하고, 각 이벤트가 정확히 1개 버전(삭제 상태 tombstone 버전 포함)에 매칭되는지 테스트한다.

### 6.3 레이어
| 레이어 | 위치 (로컬 / 클라우드) | 형식 | 원칙 |
|---|---|---|---|
| raw | 로컬 `lake/raw/` / GCS `raw/` | 원본 압축 CSV(`.csv.gz`, `.zip`, 6.1) | 수정 금지. 수집기만 새 파일 추가 가능(8.5) |
| bronze | `bronze_real/event_date=…`, `bronze_stream` | Parquet | 값은 그대로, ID 부여. 파티션은 버전 디렉터리로 게시(8.5) |
| silver | `silver_events/event_date=…` | Parquet | 정제·표준화, `data_origin`, `quality_flags`, 세션 키. 버전 디렉터리로 게시(8.5) |
| fault_test | `fault_test__<fault_batch_id>__{bronze,silver,quarantine,tmp,eval}` | Parquet·JSON | 평가 전용, DW 적재 금지(9.1) |
| quarantine | `quarantine_bronze_split`, `quarantine_silver` | Parquet | 규칙 위반 행과 사유. 분할 단계 격리와 정제 단계 격리를 분리 |
| DW staging | PostgreSQL / BigQuery `stg_run_{run_id}` | 테이블 | run별 임시 |
| DW core·marts | `core`, `marts` (게시본) | 스타 스키마·마트 | 검증 통과본만 |
| ops | `ops` | 메타데이터 | 실행·품질·비용·manifest |

**데이터셋 이름 규칙 (v9)**: 위 표의 lake 경로 첫 부분은 `lake_io`의 **평평한 데이터셋 이름**이다(`/` 없음). 실제 위치는 `lake/data/<dataset>/<partition>/v=<run_id>/`, 포인터는 `lake/data/_manifests/<dataset>/<partition>.json`이다. 이름이 경로 한 칸이므로 `bronze_real`과 `bronze_real_x` 같은 문자열 접두 관계는 저장 경로 충돌을 만들지 않는다.
- **real 계열**: 코드의 고정 허용 목록(`bronze_real`, `bronze_stream`, `silver_events`, `quarantine_bronze_split`, `quarantine_silver`)에 있는 이름만 쓴다.
- **fault 계열**: 검증된 `fault_batch_id`와 고정 layer 집합(`bronze`, `silver`, `quarantine`, `tmp`, `eval`)으로 생성 함수가 만든 `fault_test__<fault_batch_id>__<layer>`만 쓴다.
- **쓰기 허용 판정**: 단순 접두 검사가 아니라 "현재 실행 모드·batch에 대해 생성된 허용 이름 중 하나인지"로 판정한다. 레지스트리 우회, 다른 batch의 fault 데이터셋, 미허용 layer, fault 모드의 real 출력 이름은 모두 거부한다(음성 시험).

### 6.4 스타 스키마 (real)
```
                dim_date ─┐
                dim_time ─┤
 dim_category ─ dim_product / dim_product_attr_combo ─┤
                dim_user ─┤
                          ├── fct_events      (그레인: source_event_id 1건)
                          ├── fct_sessions    (그레인: 세션 키 1개)
                          ├── fct_orders      (그레인: 구매가 있는 세션 1개)
                          └── fct_order_items (그레인: 주문 × 상품)
```

| 테이블 | 그레인 | 주요 컬럼 |
|---|---|---|
| `dim_date`, `dim_time` | 날짜, 분 | 표준 날짜·시간 속성 |
| `dim_category` | category_id | category_code, 분해된 대·중·소 분류, 결측 여부 |
| `dim_user` | user_id | 첫 관측일, 첫 구매일(누적 규칙 4.4), 첫 구매 코호트 월 |
| `fct_events` | source_event_id | event_ts_utc, event_date, date_key, time_key, user_id, session_key, product_id, attr_combo_sk, category_id, event_type, price_at_event, quality_flags, data_origin(항상 real) |
| `fct_sessions` | session_key | session_start_date(파티션), 시작·종료, 이벤트 수, view/cart/purchase 이벤트 수, 단계 도달 여부, session_status(4.4), long_session, data_origin |
| `fct_orders` | session_key (구매 있음) | session_start_date(파티션), 주문 시각 = 세션 내 첫 purchase 시각, `purchase_event_count`, `purchase_price_sum`, 사용자 첫 주문 여부(정렬: 주문 시각 → session_key 사전순), data_origin |
| `fct_order_items` | session_key × product_id | session_start_date(파티션), `purchase_event_count`, `purchase_price_sum`, `distinct_price_count`, `min_price`, `max_price` (수량으로 해석하지 않음), data_origin |

`data_origin`은 2.1 원칙에 따라 real 팩트·마트에도 컬럼으로 두고 값은 항상 `real`이며, 테스트로 검사한다.

금액은 소수점 오차를 피하기 위해 고정소수점(예: NUMERIC/DECIMAL)으로 저장하고, 통화 단위는 데이터 설명에 없으므로 ‘단위 미상’으로 표기한다.

### 6.5 분석 마트 (real 전용)
| 마트 | 그레인·내용 |
|---|---|
| `mart_daily_kpi` | 날짜: 활성 사용자, 세션, 단계별 도달 세션, 주문, 근사 구매액 |
| `mart_funnel_reach` | 날짜(session_start_date) × 카테고리: 세션×카테고리 그레인의 단계 **도달** 수(비순서). 일별 집계 마트로 게시(9.3) |
| `mart_funnel_ordered` | 날짜(session_start_date) × 카테고리: 같은 상품 기준 view→cart→purchase **순서 통과** 수. 일별 집계 마트로 게시(9.3) |
| `mart_cart_abandonment` | cart가 있는 (세션, 상품): 첫 cart 시각, 완전 관측 여부(C), C 안이면 10.2 배타적 결과 분류, C 밖이면 관측된 결과만 기록, `late_same_session_purchase`. **적재 범위 backfill 후 전체 재빌드**(9.3) |
| `mart_category_performance` | 카테고리·브랜드·가격대: 조회 세션, 구매 세션, 구매율, 최소 표본 충족 여부. 기간 전체 마트(9.3) |
| `mart_cohort_retention` | 첫 구매 월 × 경과 월: 달력 월 리텐션, 고정 추적 누적 재구매(10.2). 기간 전체 마트(9.3) |
| `mart_rfm` | 사용자: 기준일, R/F/M, 점수, 세그먼트, 규칙 버전. 기간 전체 마트(9.3) |
| `mart_time_pattern` | 요일 × 시간대(UTC): 세션, 구매율. 기간 전체 마트(9.3) |

### 6.6 dbt 테스트
- 그레인 키 고유성·not null, 허용값(event_type, data_origin), 팩트 → 차원 관계.
- 팩트·마트에 real 외 행(`fault_test`, `replay`) 0건.
- `mart_funnel_ordered`: 뒤 단계 수 > 앞 단계 수이면 **오류**. `mart_funnel_reach`: 역전 가능하므로 경고 대신 비율을 리포트(L 반영).
- `lab.dim_product_scd2`: product_id별 구간 비중첩, 삭제되지 않은 상품은 현재 버전 정확히 1개·삭제된 상품은 0개(6.2), **연습용 팩트 각 행이 정확히 1개 버전에 매칭**, 방법 A·B 결과 비교 리포트.
- `fct_events.attr_combo_sk`: 모든 행이 `dim_product_attr_combo`에 존재.
- 세션 귀속: 세션 키가 두 귀속일에 동시에 존재하지 않음, `session_index`와 `fct_sessions`의 귀속일 일치.

---

# 설정 v2 오프라인 검증

잠긴 프로젝트 의존성이 준비된 환경에서 저장소 루트 기준으로 다음을 실행한다.

```sh
uv run --locked --offline ./scripts/elp source validate ./source.yaml
```

실행 파일은 `scripts/elp`다. `scripts` 디렉터리가 PATH에 포함된 환경에서는
`elp source validate ./source.yaml`로 같은 명령을 실행할 수 있다. 기존 명령이나
프로젝트 패키징 방식은 바꾸지 않는다. YAML은 기존 프로젝트가 사용하는 PyYAML로 읽는다.

표준 출력은 JSON이며, 설정 유효성(`configuration_valid`)과 실행 가능 여부
(`execution_ready`)를 구분한다. 키 경로의 확정 위반은 `errors`, 증거 부족은
`unresolved`에 기록한다.

- `2`: 잘못된 명령 사용 또는 설정 로드·검증 오류. 검증 오류에는 JSON을 출력한다.
- `3`: 설정은 유효하지만 실행할 수 없다. 전체 실행 검증을 수행하지 않는 이 후보에서는 정본 예제도 `3`이다.
- `0`: 실행 판정이 완료된 경우에 예약된 코드이며, 현재 오프라인 명령에서는 반환하지 않는다.

DB, 운영 메타데이터, 비밀 저장소에 연결하거나 실행하지 않는다. 실효 권한·키 유일성 등
`inspect` 대역 시험 결과는 개발 근거일 뿐 입력 설정을 실행 가능으로 승격하는 증거가 아니다.

v21의 `op: custom` 마트에는 `name`과 함께 `sql_sha256`(소문자 16진수 64자리),
`generated_by`(CLI 이름과 버전), `approved_by`, `approved_at`(시간대가 있는
RFC 3339 시각을 따옴표로 감싼 문자열), `label`(`LLM 생성 · 검토 전` 또는
`검토됨`)을 기록한다. 이 설정은 승인된 SQL 파일의 바이트를 확인해야 한다는
`approved_sql_evidence_unconfirmed`를 반환하며 명령 종료 코드는 `3`이다.
실행 경로에서는 승인된 설정과 SQL의 해시 일치, 사람 승인, SQL 안전 검사가 필요하다.

`connection.kind: postgres`에는 `secret_ref`, `read_from: replica_or_cdc` 및
최상위 `tables`가 필요하다. `read_only`를 명시하면 `true`여야 한다.
`relationships`의 양 끝 테이블은 `tables`에 선언해야 한다. 열의 존재 여부와
키·권한 증거는 Postgres 메타데이터 점검에서 확인한다.

`connection.kind: file`에는 최상위 `files`에 비어 있지 않은 경로 문자열을 하나
이상 적는다. 중복 항목, `tables`, Postgres 연결 옵션, 테이블 관계 항목은 오류다.
경로에 있는 파일을 열지 않고 목록 구조를 검사하므로 유효한 설정에도
`file_reader_evidence_unconfirmed`를 반환한다.

두 내부 inspect 함수는 Postgres 설정만 처리한다. 파일 설정은
`connection.kind`의 `inspect_requires_postgres`로 중단하며 카탈로그 커서나
테스트 제공자를 호출하지 않는다. 일반 `elp source inspect`는 승인된 제공자가
필요하다.

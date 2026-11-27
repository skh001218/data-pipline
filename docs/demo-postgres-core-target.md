# P1 데모 PostgreSQL 최소 물리 대상 — 오프라인 후보

정본 `docs/plan-detail/12-generic-db-mart.md:413–429`(§18.14 테이블 목록), `:443–448`(§18.15 MVP) 및 #152 `e2482930a1f667e46fae802614a531b1466a14b5`의 두 `demo_input_*` 매퍼 출력에만 근거한다. #153 `3ce433be87142ddc80d39d879784b25f2134caa3`의 기존 writer 주입 경계에서 동작한다. 물리 타입과 스키마 명명은 이 데모 후보의 구현 선택이며 운영 계약이 아니다.

각 실행은 32자리 소문자 16진수 run ID와 고정 소스 접미사로 `elp_demo_<run_id>_<source>`를 사용한다. 허용 소스는 `rees46`, `nasa_http`, `online_retail_ii`뿐이다. 따라서 향후 보강되더라도 두 `products`는 서로 다른 스키마에 속하며 동일 엔터티임을 가정하지 않는다. 현재 어느 쪽 `products`에도 INSERT를 발행하지 않는다.

| 소스·테이블 | NOT NULL | NULL 허용 |
|---|---|---|
| `rees46.app_events` | `text`: source_id, event_id, event_type, product_id, user_id, user_session, session_key; `timestamptz`: created_at; `text[]`: quality_flags | `text`: category_id, category_code, brand; `numeric`: price |
| `nasa_http.access_log` | `text`: source_id, event_id, action, object_id; `timestamptz`: event_ts_utc; `date`: event_date; `jsonb`: attributes; `text[]`: quality_flags | `text`: actor_id, session_key |
| `online_retail_ii.order_items` | `text`: order_id, event_id, product_id; `bigint`: line_no; `timestamptz`: created_at; `numeric`: quantity, unit_price | 없음 |

`numeric`에는 강제 반올림이나 임의 정밀도·스케일을 두지 않는다. NASA `attributes`의 method/protocol은 문자열 또는 null, bytes는 기존 리더의 문자열(누락 표기 `-` 포함)이다. 항상 null인 `amount`·`quantity`는 물리 타입을 추정하지 않고 제외한다. `data_origin`은 만들지 않는다. `event_id`, `order_id`, `line_no`는 기존 관측/기술 식별자로 보존하지만 이 후보가 PK·FK·UNIQUE, 교차 파일 유일성, UPSERT 또는 행 대체 정책을 확정하지 않는다.

**이번 스코프에서 제외:** REES46 `products`, `categories`와 Retail `orders`, `customers`, `products`. 기존 매퍼는 호출되므로 입력과 EOF는 정상 검증하지만 이 다섯 테이블은 의도적으로 쓰지 않는다. 관측 ID에서 대표 속성·상품 관계를 만들지 않으며, Retail 주문 생애주기·합계·고객 등급도 미확인이다. 승인된 이름 이외의 테이블 및 열은 거부한다.

**실행 경계:** `CoreDemoPostgresWriter`는 기본 등록되지 않는다. 호출자는 별도로 승인된 격리 DB, 해당 스키마 및 대상 테이블의 소유·레이아웃 사전 확인, 독립적이고 이미 열린 비-autocommit 트랜잭션과 커서, 실행 기한 및 자원 회수를 책임진다. 기존 데이터가 있거나 트랜잭션에 무관한 변경이 있으면 이 후보를 사용하지 않는다. 후보는 연결을 열거나 닫지 않고 트랜잭션을 시작하거나 DDL을 실행하지 않는다. 기존 일괄 흐름이 쓰기 실패에서 주입된 트랜잭션의 rollback을 호출하며, 커밋 응답 불명 시 재시도하지 않는다. 합성 커서 검사는 실제 SQL 실행, 물리 제약·소유권 증명 또는 제품 통과가 아니다.

# 1단계 결과 보고서 (SQL + Python: 10월 수집, 날짜 분할, 프로파일링, 지표 정의서 v1)

- 작성: 알프, 2026-11-21
- 기준: 기획서 v15, CRITICAL-PATH-R4(`3ca6d425…`)
- r2: Veri 판정의 보고서 정정 사항을 반영했다. r1(`84808f28…`)은 보존한다.

## 1. 산출물
| 산출물 | 위치·근거 | 검증 |
|---|---|---|
| 기능 코드 | main `748f3abf` (PR #4~#35) | 각 PR 검토 통과 |
| 10월 원본 보관 | `lake/raw/2019-Oct.csv.zip`, SHA `cb9a926b…` | 0단계·1단계 |
| 10월 bronze (날짜 분할, 활성) | run `stage1-oct-full-001` | ③ Veri 사후 확인 PASS(`phase3-postrun-verdict.md`) |
| 프로파일 보고 | `profile-report.json` (`ac196e24…`) | ④ Veri 수락 PASS(`profile-result-verdict.md` `88b417bb…`). 기존 wrapper 1회 결과의 식별과 내부 정합성에 대한 수락이다 |
| 지표 정의서 v1 | `metrics-definition-v1.md` (알프 r2 전달본) | ④ Veri r2 변경분 검토 PASS. 잠정·미정·이월 항목은 문서에 명시한 범위를 유지한다 |

## 2. 10월 실행 결과
- 원본 42,448,764행 = bronze 42,448,764 + 격리 0. 31개 날짜 파티션, 최종 Parquet 455개(4,018,199,685 B)
- 내부 gate 모두 true: CRC, 전체 CSV, 헤더, 행 수 3중 대조, 이벤트 ID 고유성
- 자원
  - cgroup MemoryMax 9,319,301,120 B(요청값과 정확히 일치), swap 0
  - 약 937 s 이내에 종료, exit 0, CONFIRMED·활성화 확인
  - 최대 RSS는 수집하지 못했다.
- 다시 실행하거나 rollback하지 않았다. 기존 PostgreSQL은 그대로 유지했다.

## 3. 데이터 이해 (프로파일 요약)
- 이벤트: view 96.1%, cart 2.2%, purchase 1.7%. `remove_from_cart`는 0건이다.
- 사용자 3,022,290명. 사용자당 이벤트 수 중앙값 4, 최대 7,436
- 세션
  - 관측된 복합 키 `(user_id, user_session)` 조합 9,244,770개. **final 세션 수가 아니다.** 원 session ID 348개가 여러 사용자에 걸쳐 재사용되어, 세션 키는 복합 키로 정했다.
  - 세션 길이 중앙값 63 s, 세션 내 최대 무이벤트 일수 최대 28일
- purchase 742,849건
  - 같은 세션에 cart가 없는 purchase 51.3%, view가 없는 purchase 0.13%
  - purchase가 여러 건인 세션 80,261개
- 결측: category_code 31.8%, brand 14.4%. 필수값 결측은 `user_session` 2행뿐이다.
- price: `price = 0` 68,673행(단위 미상), 음수 0. 중앙값 162.93, 최대 2,574.07
- 같은 내용의 중복 행: 초과 30,220행(0.07%)
- 상품 속성: category_id 변동 0, brand 변동 137개 상품

## 4. 기획 대비 변경과 이월
- **RSS 원인 규명 matrix는 선행 조건에서 뺐다**(R4 supersede). 대신 cgroup 상한과 기존 gate로 안전을 확보했다. matrix는 후속 backlog로 넘겼다.
- 30M 선행 실행은 생략했다(A안, 탐정 위임 승인).
- 지표 실데이터 계산은 2단계로 넘겼다(PROFILE-BINDING-001 r2).
- observation_end는 명목 월 경계에 대한 잠정 가정이다(완전성은 독립 근거가 없어 확정하지 않았다). 잠정값(K, 장기 세션, price 극단, 가격대, F 구간)과 이월 항목(D, 리텐션, 세그먼트, 최소 표본)은 지표 정의서 v1 1장에 정리했다.
- 프로파일에 없는 값: 사용자별 주문 수 분포, 세션 gap·price 상세 히스토그램
- 후속 backlog
  - RSS matrix, bounded 50k, 통합 CODEPASS, A 후속 검토
  - 15M 첫 cap0 실패 원인
  - `docs/work-status.md` 갱신. 알프가 관리하는 문서로, 미반영 상태이며 최신 상태는 알프 STATUS-LOG에 기록하고 있다. 이전 갱신 시도는 도구 실행 승인에 응답이 없어 차단됐다.

## 5. 1단계 완료 판정
`gate-result.md`에서 Veri가 판정한다. 이 보고서는 판정 입력이다.

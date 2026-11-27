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

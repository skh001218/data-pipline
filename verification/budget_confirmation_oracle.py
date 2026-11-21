"""완료 trial에서 종료 확인과 child 자체 RSS 관측의 순서만 검산한다."""


def confirmation_causality(trial):
    """기록된 확인 시각과 그보다 늦은 자체 관측을 반환한다.

    완료 trial의 생산자 필드 구조와 정수 시각을 전제한다. 확인이
    기록되지 않은 역할은 비교 대상에서 제외한다.
    """
    checked_by_role = {}
    late_observations = []
    if trial["status"] == "completed_private_trial":
        for role, watch in trial["children"].items():
            if "exit_transition" not in watch:
                continue
            transition = watch["exit_transition"]
            # 확인 지연은 WEXITED 호출 뒤의 checked에서 최초 관측 시각을 뺀 값이다.
            checked = transition["monotonic_ns"] + transition["confirmation_delay_ns"]
            checked_by_role[role] = checked
            # 자체 checkpoint는 결과 쓰기 전에 실행된다. 부모 표본은 여기서 읽지 않는다.
            for section in ("budget_rss", "phases"):
                for name, observation in watch["result"][section].items():
                    timestamp = observation["monotonic_ns"]
                    if timestamp > checked:
                        late_observations.append({
                            "field": f"children.{role}.result.{section}.{name}.monotonic_ns",
                            "observed_ns": timestamp,
                            "confirmation_end_ns": checked,
                        })

    status = "not_applicable"
    if checked_by_role:
        status = "invalid" if late_observations else "valid"
    return {"status": status, "checked_by_role": checked_by_role, "late_observations": late_observations}

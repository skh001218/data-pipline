"""RSS r3 결과 JSON에서 비운영 진단 근거와 미정 운영 항목을 반환한다."""

import hashlib
import json
import math
import re
from collections.abc import Mapping


SCHEMA = "private.rss-synth001.r3"
SYNTHETIC_PROVENANCE = "SYNTHETIC_NON_OPERATING_NO_APPROVAL"
R3_SHA256 = "b82ca941ca23971b184d587dec6f6668cd014c03ccd34edf06494a99b1d130b5"
BASELINE_SHA256 = "39f3a8da3aa01d4f2099e3bafd4c22396473731c347f905536875eb04be24692"
VERSIONS = {"python": "3.13.18", "duckdb": "2.0.0", "pyarrow": "26.0.1"}
MODES = {"writer-only": ("writer",), "gate-only": ("prep", "gate"), "combined": ("combined",)}
MODE_CODES = {"writer-only": "a", "gate-only": "b", "combined": "c"}
PHASES = {
    "writer": ("writer_start", "after_intermediate", "writer_end"),
    "prep": ("writer_start", "after_intermediate", "writer_end"),
    "gate": ("gate_start", "gate_end"),
    "combined": ("writer_start", "after_intermediate", "writer_end", "gate_start", "gate_end"),
}
SCHEDULE = [(rows, repetition, mode) for rows in (50_000, 200_000, 1_000_000)
            for repetition in (1, 2, 3) for mode in MODES]
TRIAL_BYTES = 2 * 1024**3
TOTAL_BYTES = 6 * 1024**3
TRIAL_NS = 900 * 10**9
TOTAL_NS = 7200 * 10**9
HWM_TOLERANCE = 2 * 1024**2
EXIT_POLL_NS = 50_000_000
EXIT_DEADLINE_NS = 10**9
BATCH_ROWS = 100_000
THREADS = 4
SHA = re.compile(r"[0-9a-f]{64}")
MEM_SETTING = re.compile(r"([0-9]+)(?:\.([0-9]+))? (bytes|B|KiB|MiB|GiB|TiB)")
UNIT_EXPONENT = {"bytes": 0, "B": 0, "KiB": 1, "MiB": 2, "GiB": 3, "TiB": 4}
REQUIRED_CODE = {
    "scripts/resource_calibration.py", "src/ingest/intermediate.py", "src/ingest/bronze_output.py",
    "src/ingest/split_gate.py", "src/ingest/pipeline.py",
}
# 생산자 기준선 inventory에서 import 대상 namespace의 SHA를 고정한다.
CODE_SHA256 = {
    "scripts/resource_calibration.py": "44426b9c934d74f4295453317e8ab22f5ae6a959e15a75cee7c57c2988c22bd7",
    "src/ingest/identity.py": "4259672d4253720cc5becf92372f23d8d96ffd35b1ce82b9f2c29cab8b033c1e",
    "src/ingest/intermediate.py": "e8c8c569bce451dc163d3f4b76fda6fad1587994349e65eaf4b99bc2d06befdc",
    "src/ingest/__init__.py": "5bc5e92f2d464d384b0506b0e239be3215370e4a36801d9519c17c01f7d5dfdb",
    "src/ingest/profiling.py": "1c16116920058ef23b75428f9c41ea5f06dbf921e0aa3c9401f3e67a9693e9b8",
    "src/ingest/run_execution.py": "221a57e03a9d6558fbdabc28fb07025899272321bc8342b7bdae856368f7ba00",
    "src/ingest/__main__.py": "cf31621fa79b0afdb796acd674bab27fdf420c15df526eed57f8b64291b19ddb",
    "src/ingest/bronze_classification.py": "e117931fff7f10efe58f979cacbcd06b5541e1eb176cc9f2cc94d9bdc1a6a182",
    "src/ingest/archive.py": "5b4088dcd02ed9a1c70833164e9d266d53eaa1d209e13b04daf2581ca8486b9d",
    "src/ingest/split_gate.py": "0118006750f2bf9865bf17f522e2e69243565341c49839568e5a9db39fe6e891",
    "src/ingest/records.py": "76d35023f524cb8d87c5bb0470a651d924e72401d2efdf6dcf7f4bbf58361e5b",
    "src/ingest/resource_budget.py": "6ae13f1a59b332f456f02a7348937d71abf87fdf23c0092c0aca6ef424f527ff",
    "src/ingest/bronze_output.py": "75b48acdbf188d79b5956cd5575c42f234ce1d0fe88b2ec83cabdd43564d9042",
    "src/ingest/pipeline.py": "84640e03fe1ab4b0f3ca64ff8a1679e9a8e6574e5a42849216a9855e451a116a",
    "src/ingest/gzip_archive.py": "935543ee759c886cc37136ed6e730983ab6770a78d56d564119e064a7c7d2281",
    "src/lake_io/staging_reader.py": "c0271193904f3e3ad45d52b2038581cf7d233f63e81892e13c076423442abbf5",
    "src/lake_io/datasets.py": "07702dd60080b38b0570a48b1fb9ea7e1edefb0f06fc214c752a864944821a2a",
    "src/lake_io/run_metadata.py": "84875c9d34f11e591a77698be5f910d8d32eaf08e025b24ae2fe18ca6f233496",
    "src/lake_io/__init__.py": "70e196cec0141871a1443be746a4f959bb405bed8153a82c502cfb93bd616f15",
    "src/lake_io/lock.py": "6527594a442199eb2c587479c188ac4b71cfcce24acafd86acf47cc623fd8c54",
    "src/lake_io/run_budget.py": "236ac77023044c1c0284ff30b44e8dd492d20c70ea1571d5a06e7004906492b7",
    "src/lake_io/staging_stats.py": "570cd081250e157ffc7d8947a24b3efce5015ff7a0a7c6a9870e3b6a7978912b",
    "src/lake_io/run_claims.py": "b8e0d3716bccce59db41942857fac5573b9815a27eca83d907adeef08591eef9",
    "src/lake_io/raw_reader.py": "0457914ca4556c197b093edc17840a8ecf70a656c9bcc20f2f1d2858a541f0e6",
    "src/lake_io/policy.py": "e1a6cf129581b19639ef0719807be0e5cbced0a35641c626da7e8bb0ae3c3d91",
    "src/lake_io/bronze_runs.py": "c9819cc9118760a93dfd0f14030a8be9bc14218387e69dc23609de7f9cc21779",
    "src/lake_io/local.py": "4b19331263d9477931c059eee3ca59ebbb121f2c9027b5a3579322c264ba5866",
}

SUMMARY_NAMES = {"matrix-completed.json", "matrix-aborted.json"}
TRIAL_FILENAMES = {
    f"{stem}{suffix}.json": (key, status)
    for key in SCHEDULE
    for rows, rep, mode in (key,)
    for stem in (f"m-{rows}-r{rep}-{MODE_CODES[mode]}", f"trial-{rows}-{rep}-{mode}")
    for suffix, status in (("", "completed_private_trial"), ("-failed", "failed"))
}


class InvalidResult(ValueError):
    """원문을 바꾸지 않고 검증 오류 위치와 이유를 전달한다."""

    def __init__(self, code, field, *, notes=None):
        """거부 코드와 원문에서 문제가 생긴 필드를 보존한다."""
        super().__init__(code)
        self.field = field
        self.notes = notes


def require(condition, code, field):
    """최적화 모드와 무관하게 조건 위반을 명시 오류로 전달한다."""
    if not condition:
        raise InvalidResult(code, field)


def natural(value, minimum=0):
    """bool을 제외한 내장 정수가 지정 하한 이상인지 확인한다."""
    return type(value) is int and value >= minimum


def sha(value):
    """소문자 64자리 SHA256 문자열인지 확인한다."""
    return type(value) is str and SHA.fullmatch(value) is not None


def fields(value, required, code, field, optional=""):
    """필수 키 누락과 명세 밖 키를 거부한다."""
    required, optional = set(required.split()), set(optional.split())
    require(type(value) is dict and required <= value.keys() <= required | optional, code, field)


def same(value, expected):
    """Python의 bool과 int 동등성을 결과 검증에 사용하지 않는다."""
    if type(value) is not type(expected):
        return False
    if type(expected) is dict:
        return value.keys() == expected.keys() and all(same(value[k], v) for k, v in expected.items())
    if type(expected) is list:
        return len(value) == len(expected) and all(same(a, b) for a, b in zip(value, expected))
    return value == expected


def unique_object(pairs):
    """JSON 객체의 중복 키를 덮어쓰지 않고 거부한다."""
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate key")
    return result


def finite_float(token):
    """유한한 JSON 실수만 해석한다."""
    value = float(token)
    if not math.isfinite(value):
        raise ValueError("non-finite number")
    return value


def reject_constant(token):
    """NaN 등 비표준 JSON 숫자 상수를 거부한다."""
    raise ValueError("invalid JSON constant")


def read_document(data):
    """원본 바이트의 SHA와 객체를 보존하며 손상 문서도 증거로 남긴다."""
    document = {"sha256": hashlib.sha256(data).hexdigest()}
    try:
        document["value"] = json.loads(data.decode("utf-8"), object_pairs_hook=unique_object,
                                      parse_float=finite_float, parse_constant=reject_constant)
    except (ValueError, RecursionError):
        document["invalid_json_hex"] = data.hex()
    return document


def summary_context(value, filename):
    """완료 및 중단 summary의 순서와 전체 schedule 분할을 검사한다."""
    code = "invalid_matrix_summary"
    status = value.get("status") if type(value) is dict else None
    require(status in ("completed_private_matrix", "aborted"), "unknown_matrix_status", "status")
    aborted = status == "aborted"
    require(aborted == (filename == "matrix-aborted.json"), code, "status")
    common = "schema status completed_trials completed_trial_ids"
    extra = "stage reasons fixture_rows failed_trial_id cancelled_trials cancelled_trial_ids"
    fields(value, f"{common} {extra}" if aborted else common, code, "summary")
    require(value["schema"] == SCHEMA, code, "schema")
    count = value["completed_trials"]
    require(natural(count) and count <= len(SCHEDULE), code, "completed_trials")
    require(same(value["completed_trial_ids"], [list(key) for key in SCHEDULE[:count]]),
            "invalid_matrix_ids", "completed_trial_ids")
    if not aborted:
        require(count == len(SCHEDULE), code, "completed_trials")
        return SCHEDULE, None
    stage = value["stage"]
    require(stage in ("fixture", "trial", "cleanup") and reasons_list(value["reasons"]), code, "stage/reasons")
    failed = SCHEDULE[count] if stage == "trial" and count < len(SCHEDULE) else None
    require(stage != "trial" or failed is not None, code, "failed_trial_id")
    remainder = SCHEDULE[count + int(failed is not None):]
    require(same(value["failed_trial_id"], list(failed) if failed else None)
            and same(value["cancelled_trials"], len(remainder))
            and same(value["cancelled_trial_ids"], [list(key) for key in remainder]),
            "invalid_matrix_ids", "failed_trial_id/cancelled_trial_ids")
    fixture_index = count - 1 if stage == "cleanup" else count
    require(0 <= fixture_index < len(SCHEDULE) and same(value["fixture_rows"], SCHEDULE[fixture_index][0]),
            code, "fixture_rows")
    return SCHEDULE[:count], failed


def reasons_list(value):
    """사유가 하나 이상인 비어 있지 않은 문자열 목록인지 확인한다."""
    return type(value) is list and bool(value) and all(type(reason) is str and reason for reason in value)


def rss_series(samples, cap, problems, field, *, proc=False):
    """같은 계수의 시계열만 비교하고 A3 허용 감소와 한도 초과를 독립 기록한다."""
    peaks = []
    decreases = []
    previous = None
    for sample in samples:
        require(type(sample) is dict and sample.keys() == {"peak_rss_bytes", "current_rss_bytes", "monotonic_ns"}
                and all(natural(n, 1) for n in sample.values()), "invalid_rss_observation", field)
        peak, current, stamp = (sample[k] for k in ("peak_rss_bytes", "current_rss_bytes", "monotonic_ns"))
        peaks.append(max(peak, current))
        if peaks[-1] > cap:
            problems.add("rss_budget_exceeded")
        if proc and current > peak:
            problems.add("rss_observations_inconsistent")
        if previous is not None:
            drop = previous["peak_rss_bytes"] - peak
            if stamp < previous["monotonic_ns"] or drop > (HWM_TOLERANCE if proc else 0):
                problems.add("rss_observations_inconsistent")
            if proc and 0 < drop <= HWM_TOLERANCE:
                decreases.append({"previous_peak_rss_bytes": previous["peak_rss_bytes"],
                                  "current_peak_rss_bytes": peak, "decrease_bytes": drop,
                                  "previous_monotonic_ns": previous["monotonic_ns"], "monotonic_ns": stamp})
        previous = sample
    return max(peaks, default=0), decreases


def validate_exit(value, pid, samples, proc_peak, wait_peak, problems, field):
    """C1의 실측 간격 기록과 1초 확인 기한을 재검산한다."""
    code = "invalid_exit_transition"
    fields(value, "monotonic_ns status confirmation_delay_ns wait_peak_rss_bytes confirmation_poll_started_ns "
           "confirmation_poll_gaps_ns confirmation_poll_max_gap_ns confirmation_poll_over_50ms_count",
           code, field, "wait4_shortfall_bytes wait4_shortfall_within_tolerance")
    stamp, delay, status = (value[k] for k in ("monotonic_ns", "confirmation_delay_ns", "status"))
    fields(status, "name_present state pid", code, field)
    require(status["name_present"] is True and same(status["pid"], pid)
            and type(status["state"]) is str and re.fullmatch(r"[RSDTtXZPIWKx]", status["state"])
            and same(value["wait_peak_rss_bytes"], wait_peak)
            and samples and natural(stamp, samples[-1]["monotonic_ns"]) and natural(delay)
            and delay <= EXIT_DEADLINE_NS, code, field)
    starts = value["confirmation_poll_started_ns"]
    require(type(starts) is list and starts and all(natural(t, stamp) and t <= stamp + delay for t in starts)
            and starts == sorted(starts), code, field)
    gaps = [end - start for start, end in zip(starts, starts[1:])]
    max_gap = max(gaps, default=None)
    require(same(value["confirmation_poll_gaps_ns"], gaps)
            and same(value["confirmation_poll_max_gap_ns"], max_gap)
            and same(value["confirmation_poll_over_50ms_count"], sum(gap > EXIT_POLL_NS for gap in gaps)),
            code, field)
    shortfall = proc_peak - wait_peak
    if shortfall > 0:
        require(same(value.get("wait4_shortfall_bytes"), shortfall)
                and same(value.get("wait4_shortfall_within_tolerance"), shortfall <= HWM_TOLERANCE), code, field)
    else:
        require("wait4_shortfall_bytes" not in value and "wait4_shortfall_within_tolerance" not in value, code, field)
    if shortfall > HWM_TOLERANCE:
        problems.add("rss_observations_inconsistent")
    return max_gap


def validate_writer(writer, manifest, rows, source, field):
    """스키마·내용 지문과 writer manifest의 행·파일 집계를 대조한다."""
    code = "invalid_writer_observation"
    fields(writer, "rows files schema_sha256 logical_sha256", code, field)
    require(same(writer["rows"], rows) and natural(writer["files"], 1)
            and sha(writer["schema_sha256"]) and sha(writer["logical_sha256"]), code, field)
    fields(manifest, "input_rows bronze_rows quarantine_rows partitions", code, field)
    totals = {"bronze_real": 0, "quarantine_bronze_split": 0}
    parts = manifest["partitions"]
    require(type(parts) is list and 0 < len(parts) <= 32, code, field)
    seen = set()
    files = 0
    for part in parts:
        require(type(part) is list and len(part) == 4, code, field)
        dataset, partition, count, part_files = part
        require(type(dataset) is str and type(partition) is str
                and (dataset == "bronze_real" and re.fullmatch(r"event_date=2019-10-(0[1-9]|1[0-6])", partition)
                     or dataset == "quarantine_bronze_split" and partition == f"source_file_id={source}")
                and (dataset, partition) not in seen and natural(count, 1)
                and natural(part_files, 1) and part_files <= count, code, field)
        seen.add((dataset, partition))
        totals[dataset] += count
        files += part_files
    require(same(manifest["input_rows"], rows) and sum(totals.values()) == rows
            and same(manifest["bronze_rows"], totals["bronze_real"])
            and same(manifest["quarantine_rows"], totals["quarantine_bronze_split"])
            and same(writer["files"], files), code, field)


def validate_gate(setting, gate, requested, prior_output, field):
    """DuckDB 원문 표기와 실제로 기록된 spill 한도를 검사한다."""
    code = "memory_setting_mismatch"
    fields(setting, "requested_bytes actual threads", code, field)
    require(same(setting["requested_bytes"], requested) and same(setting["threads"], THREADS), code, field)
    actual = setting["actual"]
    match = MEM_SETTING.fullmatch(actual) if type(actual) is str else None
    require(match is not None, code, field)
    whole, fraction, unit = match.groups()
    fraction = fraction or ""
    quantum = 1024 ** UNIT_EXPONENT[unit]
    # scale은 표시된 소수점 정밀도이며 정수 산술로 원 단위를 비교한다.
    try:
        displayed = int(whole + fraction) * quantum
    except ValueError:
        raise InvalidResult(code, field) from None
    require(abs(displayed - requested * 10 ** len(fraction)) < quantum, code, field)
    code = "invalid_gate_observation"
    fields(gate, "spill_peak_bytes spill_samples before_total_bytes before_trial_bytes spill_limit_bytes", code, field)
    require(all(natural(value) for value in gate.values()) and natural(gate["spill_samples"], 1)
            and 0 <= gate["before_trial_bytes"] - prior_output <= gate["before_total_bytes"]
            and gate["spill_peak_bytes"] <= gate["spill_limit_bytes"]
            and gate["spill_limit_bytes"] == min(TOTAL_BYTES - gate["before_total_bytes"],
                                                TRIAL_BYTES - gate["before_trial_bytes"]), code, field)


def child_facts(watch, role, trial, prior_output, problems):
    """측정 child와 준비 child 각각의 원시 관측 및 파생값을 대조한다."""
    field = f"children.{role}"
    code = "invalid_child_result"
    fields(watch, "samples outputs pid wait_peak_rss_bytes reaped residual_group signals lifetime_peak_rss_bytes "
           "safety_peak_rss_bytes result hwm_decrease_within_tolerance hwm_decrease_count hwm_decrease_max_bytes "
           "hwm_decrease_events", code, field,
           "exit_transition proc_vm_hwm_max_bytes proc_max_minus_wait4_bytes")
    pid, wait = watch["pid"], watch["wait_peak_rss_bytes"]
    require(natural(pid, 1) and natural(wait, 1) and watch["reaped"] is True and watch["residual_group"] is False
            and same(watch["signals"], []) and same(watch["lifetime_peak_rss_bytes"], wait), code, field)
    result = watch["result"]
    fields(result, "schema role pid input_sha256 code versions phases budget_rss writer manifest duckdb gate "
           "child_start_mem_available_bytes safety_peak_rss_bytes", code, field)
    require(result["schema"] == SCHEMA and result["role"] == role and same(result["pid"], pid)
            and result["input_sha256"] == trial["input_sha256"]
            and natural(result["child_start_mem_available_bytes"], 1), code, field)
    require(same(result["versions"], VERSIONS), "version_mismatch", f"{field}.result.versions")
    pins = result["code"]
    require(type(pins) is dict and REQUIRED_CODE <= pins.keys() <= CODE_SHA256.keys(),
            "code_pin_mismatch", f"{field}.result.code")
    for path, value in pins.items():
        require(sha(CODE_SHA256[path]) and same(value, {"origin": path, "sha256": CODE_SHA256[path], "pr30_equal": True}),
                "code_pin_mismatch", f"{field}.result.code.{path}")
    validate_writer(result["writer"], result["manifest"], trial["rows"], trial["input_sha256"], field)
    if role in ("gate", "combined"):
        validate_gate(result["duckdb"], result["gate"], trial["memory_limit_request_bytes"], prior_output, field)
    else:
        require(result["duckdb"] is None and result["gate"] is None, code, field)
    phases, budget = result["phases"], result["budget_rss"]
    fields(phases, " ".join(PHASES[role]), "invalid_rss_observation", f"{field}.result.phases")
    fields(budget, "start end", "invalid_rss_observation", f"{field}.result.budget_rss")
    samples = watch["samples"]
    require(type(samples) is list, "invalid_rss_observation", f"{field}.samples")
    cap = trial["rss_cap_bytes"]
    proc_safety, decreases = rss_series(samples, cap, problems, f"{field}.samples", proc=True)
    self_safety, _ = rss_series([budget["start"], *(phases[p] for p in PHASES[role]), budget["end"]],
                               cap, problems, f"{field}.result")
    if wait > cap:
        problems.add("rss_budget_exceeded")
    if wait < budget["end"]["peak_rss_bytes"]:
        problems.add("rss_observations_inconsistent")
    proc_peak = max((sample["peak_rss_bytes"] for sample in samples), default=None)
    difference = proc_peak - wait if proc_peak is not None else None
    for key, expected in (("proc_vm_hwm_max_bytes", proc_peak), ("proc_max_minus_wait4_bytes", difference)):
        if expected is None:
            require(key not in watch, "rss_summary_mismatch", f"{field}.{key}")
        else:
            require(same(watch.get(key), expected), "rss_summary_mismatch", f"{field}.{key}")
    max_gap = None
    if "exit_transition" in watch:
        max_gap = validate_exit(watch["exit_transition"], pid, samples, proc_peak, wait, problems,
                                f"{field}.exit_transition")
    drop_max = max((event["decrease_bytes"] for event in decreases), default=0)
    for key, expected in (("hwm_decrease_within_tolerance", bool(decreases)), ("hwm_decrease_count", len(decreases)),
                          ("hwm_decrease_max_bytes", drop_max), ("hwm_decrease_events", decreases),
                          ("safety_peak_rss_bytes", max(wait, proc_safety))):
        require(same(watch[key], expected), "rss_summary_mismatch", f"{field}.{key}")
    safety = max(wait, proc_safety, self_safety)
    require(same(result["safety_peak_rss_bytes"], safety), "rss_summary_mismatch", f"{field}.result.safety_peak_rss_bytes")
    outputs = watch["outputs"]
    require(type(outputs) is list and len(outputs) >= 2, "invalid_output_observation", f"{field}.outputs")
    previous = 0
    for item in outputs:
        fields(item, "monotonic_ns total_bytes trial_bytes", "invalid_output_observation", f"{field}.outputs")
        require(natural(item["monotonic_ns"], max(1, previous)) and natural(item["total_bytes"])
                and natural(item["trial_bytes"]), "invalid_output_observation", f"{field}.outputs")
        previous = item["monotonic_ns"]
    for index, item in enumerate(outputs):
        trial_bytes, total_bytes = item["trial_bytes"], item["total_bytes"]
        # gate의 첫 부모 관측은 prep의 누계만 담는다. 이후에는 이번 역할의 증가분을 비교한다.
        gate_initial = role == "gate" and index == 0
        valid = trial_bytes == prior_output if gate_initial else 0 <= trial_bytes - prior_output <= total_bytes
        if not valid:
            code = "gate_prior_output_mismatch" if gate_initial else "output_counter_mismatch"
            raise InvalidResult(code, f"{field}.outputs[{index}].trial_bytes", notes={
                "scope": "completed_child_output_observation",
                "prior_output_bytes": prior_output, "total_bytes": total_bytes, "trial_bytes": trial_bytes,
            })
    output = max(item["trial_bytes"] for item in outputs)
    total = max(item["total_bytes"] for item in outputs)
    if result["gate"] is not None:
        gate = result["gate"]
        output = max(output, gate["before_trial_bytes"] + gate["spill_peak_bytes"])
        total = max(total, gate["before_total_bytes"], gate["spill_peak_bytes"])
    if output > TRIAL_BYTES:
        problems.add("output_budget_exceeded")
    if total > TOTAL_BYTES:
        problems.add("disk_budget_exceeded")
    return {"wait_peak_rss_bytes": wait, "proc_vm_hwm_max_bytes": proc_peak,
            "proc_max_minus_wait4_bytes": difference, "hwm_decrease_within_tolerance": bool(decreases),
            "hwm_decrease_count": len(decreases), "hwm_decrease_max_bytes": drop_max,
            "exit_confirmation_poll_max_gap_ns": max_gap,
            "safety_peak_rss_bytes": safety, "output_high_water_bytes": output,
            "observed_total_disk_high_water_bytes": total}


def validate_child_timestamps(watch, role):
    """완료 child의 시각을 부모 감시 범위와 기록된 종료 확인 시각에 결속한다."""
    # 생산자는 첫 출력 관측 뒤에 child를 시작하고 완료 결과를 읽은 뒤 다시 관측한다.
    first = watch["outputs"][0]["monotonic_ns"]
    last = watch["outputs"][-1]["monotonic_ns"]

    def within_watch(stamp, field, **details):
        """부모 관측 경계를 벗어난 시각과 비교에 사용한 값을 기록한다."""
        if not first <= stamp <= last:
            raise InvalidResult("child_timestamp_outside_watch", f"children.{role}.{field}", notes={
                "scope": "completed_child_parent_watch_interval",
                "watch_first_ns": first, "watch_last_ns": last, "observed_ns": stamp, **details,
            })

    result = watch["result"]
    budget = result["budget_rss"]
    child_stamps = [("result.budget_rss.start.monotonic_ns", budget["start"]["monotonic_ns"]),
                    *((f"result.phases.{phase}.monotonic_ns", result["phases"][phase]["monotonic_ns"])
                      for phase in PHASES[role]),
                    ("result.budget_rss.end.monotonic_ns", budget["end"]["monotonic_ns"])]
    for field, observed in child_stamps:
        within_watch(observed, field)
    for index, sample in enumerate(watch["samples"]):
        within_watch(sample["monotonic_ns"], f"samples[{index}].monotonic_ns")
    if "exit_transition" in watch:
        transition = watch["exit_transition"]
        stamp, delay = transition["monotonic_ns"], transition["confirmation_delay_ns"]
        within_watch(stamp, "exit_transition.monotonic_ns")
        for index, started in enumerate(transition["confirmation_poll_started_ns"]):
            within_watch(started, f"exit_transition.confirmation_poll_started_ns[{index}]")
        # 생산자의 지연은 확인 완료 시각에서 종료 관측 시각을 뺀 값이다.
        confirmation_end = stamp + delay
        within_watch(confirmation_end, "exit_transition.confirmation_delay_ns",
                     exit_observed_ns=stamp, confirmation_delay_ns=delay)
        # child 자체 RSS는 WEXITED 확인 전에 기록된다. 부모의 출력 관측은 확인 뒤에도 이어진다.
        for field, observed in child_stamps:
            if observed > confirmation_end:
                raise InvalidResult("child_timestamp_after_confirmation", f"children.{role}.{field}", notes={
                    "scope": "completed_child_exit_confirmation",
                    "observed_ns": observed, "confirmation_end_ns": confirmation_end,
                    "exit_observed_ns": stamp, "confirmation_delay_ns": delay,
                })


COMMON_TRIAL = "schema status mode rows repetition input_sha256 batch_rows threads children completed_roles"
TRIAL_CAPS = "start_mem_available_bytes rss_cap_bytes memory_limit_request_bytes"
TRIAL_MEASURED = ("measured_role measured_phases measured_lifetime_peak_rss_bytes "
                  "measured_phase_boundary_peak_rss_bytes stage_elapsed_ns writer duckdb output_high_water_bytes")


def trial_context(trial, key, expected_status):
    """명시된 파일명과 JSON 축의 값·타입을 정확히 맞춘다."""
    status = trial.get("status") if type(trial) is dict else None
    require(status in ("completed_private_trial", "failed"), "unknown_trial_status", "status")
    require(status == expected_status, "trial_status_filename_mismatch", "status")
    rows, repetition, mode = key
    for field, expected in (("schema", SCHEMA), ("rows", rows), ("repetition", repetition), ("mode", mode),
                            ("batch_rows", BATCH_ROWS), ("threads", THREADS)):
        require(same(trial.get(field), expected), "trial_context_mismatch", field)
    require(sha(trial.get("input_sha256")), "trial_context_mismatch", "input_sha256")


def validate_failed(trial, key):
    """중단 지점별 가변 관측은 원문을 보존하고 공통 실패 계약을 검사한다."""
    code = "invalid_failed_trial"
    fields(trial, f"{COMMON_TRIAL} failed_stage reasons", code, "trial",
           f"{TRIAL_CAPS} {TRIAL_MEASURED} elapsed_ns partial_phases failed_child_rss")
    roles = MODES[key[-1]]
    completed = trial["completed_roles"]
    require(type(completed) is list and same(completed, list(roles[:len(completed)]))
            and type(trial["children"]) is dict and set(completed) <= trial["children"].keys() <= set(roles)
            and trial["failed_stage"] in ("starting", "comparison", *roles)
            and reasons_list(trial["reasons"]), code, "failed_stage/reasons/children")


def trial_facts(trial, key, problems):
    """완료 trial의 요약값을 child 관측에서 재계산하고 진단 한도 여유를 낸다."""
    fields(trial, f"{COMMON_TRIAL} {TRIAL_CAPS} {TRIAL_MEASURED} elapsed_ns", "invalid_trial", "trial")
    rows, repetition, mode = key
    available = trial["start_mem_available_bytes"]
    require(natural(available, 2) and same(trial["rss_cap_bytes"], available * 3 // 5)
            and same(trial["memory_limit_request_bytes"], available // 2), "trial_cap_mismatch", TRIAL_CAPS)
    duration = trial["elapsed_ns"]
    require(natural(duration), "invalid_trial_counter", "elapsed_ns")
    if duration > TRIAL_NS:
        problems.add("trial_time_budget_exceeded")
    roles = MODES[mode]
    require(same(trial["completed_roles"], list(roles)), "trial_context_mismatch", "completed_roles")
    fields(trial["children"], " ".join(roles), "trial_context_mismatch", "children")
    children = {}
    prior_output = 0
    for role in roles:
        child = child_facts(trial["children"][role], role, trial, prior_output, problems)
        children[role] = child
        # gate-only에서 gate가 받는 이월분은 prep의 출력 최댓값이다.
        prior_output = child["output_high_water_bytes"]
    role = roles[-1]
    measured = trial["children"][role]["result"]
    phases = measured["phases"]
    elapsed = {stage: phases[f"{stage}_end"]["monotonic_ns"] - phases[f"{stage}_start"]["monotonic_ns"]
               for stage in ("writer", "gate") if f"{stage}_end" in phases}
    if mode == "gate-only":
        prep = trial["children"]["prep"]["result"]
        require(same(prep["writer"], measured["writer"]) and same(prep["manifest"], measured["manifest"]),
                "writer_outputs_mismatch", "children.prep/gate")
    boundary = phases[PHASES[role][-1]]["peak_rss_bytes"]
    lifetime = children[role]["wait_peak_rss_bytes"]
    output = children[role]["output_high_water_bytes"]
    for field, expected in (("measured_role", role), ("measured_phases", phases), ("stage_elapsed_ns", elapsed),
                            ("measured_lifetime_peak_rss_bytes", lifetime), ("writer", measured["writer"]),
                            ("measured_phase_boundary_peak_rss_bytes", boundary), ("duckdb", measured["duckdb"]),
                            ("output_high_water_bytes", output)):
        require(same(trial[field], expected), "trial_observation_mismatch", field)
    safety = max(child["safety_peak_rss_bytes"] for child in children.values())
    disk = max(child["observed_total_disk_high_water_bytes"] for child in children.values())
    require(output == max(child["output_high_water_bytes"] for child in children.values()),
            "trial_observation_mismatch", "output_high_water_bytes")
    # 같은 trial의 경계 관측 시각 차이는 elapsed_ns의 관측 가능한 하한이다.
    watches = trial["children"]
    first = watches[roles[0]]["outputs"][0]["monotonic_ns"]
    last = watches[role]["outputs"][-1]["monotonic_ns"]
    ordered_watches = all(watches[r]["outputs"][-1]["monotonic_ns"] <= watches[n]["outputs"][0]["monotonic_ns"]
                          for r, n in zip(roles, roles[1:]))
    if not (ordered_watches and 0 <= last - first <= duration and all(0 <= ns <= duration for ns in elapsed.values())):
        raise InvalidResult("trial_observation_mismatch", "elapsed_ns", notes={
            "scope": "completed_trial_recorded_watch_span",
            "watch_first_ns": first, "watch_last_ns": last, "watch_span_ns": last - first,
            "trial_elapsed_ns": duration, "role_watches_ordered": ordered_watches, "stage_elapsed_ns": elapsed,
        })
    # 종료 지연을 포함한 각 역할의 관측 구간은 위에서 검사한 trial 범위 안에 있다.
    for current_role in roles:
        validate_child_timestamps(watches[current_role], current_role)
    setting = measured["duckdb"]
    return {
        "rows": rows, "mode": mode, "repetition": repetition, "children": children,
        "measured_lifetime_peak_rss_bytes": lifetime, "measured_phase_boundary_peak_rss_bytes": boundary,
        "stage_elapsed_ns": elapsed,
        "trial_safety_peak_rss_bytes": safety, "rss_margin_bytes": trial["rss_cap_bytes"] - safety,
        "elapsed_ns": duration, "elapsed_margin_ns": TRIAL_NS - duration,
        "output_high_water_bytes": output, "output_margin_bytes": TRIAL_BYTES - output,
        "observed_total_disk_high_water_bytes": disk, "observed_disk_margin_bytes": TOTAL_BYTES - disk,
        "duckdb_actual": setting["actual"] if setting else None,
        "memory_limit_requested_bytes": setting["requested_bytes"] if setting else None,
        "memory_request_margin_bytes": trial["memory_limit_request_bytes"] - setting["requested_bytes"] if setting else None,
        "fits_diagnostic_caps": not problems,
    }


def grouped_facts(facts):
    """검증 가능한 진단 관측만 행 수와 모드로 묶고 반복 범위를 표시한다."""
    metrics = ("measured_lifetime_peak_rss_bytes", "measured_phase_boundary_peak_rss_bytes",
               "trial_safety_peak_rss_bytes", "elapsed_ns", "output_high_water_bytes",
               "observed_total_disk_high_water_bytes", "memory_limit_requested_bytes", "rss_margin_bytes",
               "elapsed_margin_ns", "output_margin_bytes", "observed_disk_margin_bytes", "memory_request_margin_bytes")
    groups = {}
    for fact in facts.values():
        if fact["fits_diagnostic_caps"]:
            groups.setdefault((fact["rows"], fact["mode"]), []).append(fact)
    report = []
    for (rows, mode), group in sorted(groups.items()):
        ranges = {}
        group.sort(key=lambda fact: fact["repetition"])
        for field in metrics:
            values = [fact[field] for fact in group if fact[field] is not None]
            ranges[field] = ({"min": min(values), "max": max(values), "spread": max(values) - min(values)}
                             if values else None)
        report.append({"rows": rows, "mode": mode, "repetitions": [fact["repetition"] for fact in group],
                       "metrics": ranges})
    return report


def build_report(documents: Mapping[str, bytes], *, provenance: str) -> dict:
    """생산자 파일명과 JSON 바이트를 받아 파일 쓰기 없이 합성 검토 보고서를 만든다."""
    if provenance != SYNTHETIC_PROVENANCE:
        raise ValueError("합성 비운영 입력 표시가 필요합니다.")
    if any(type(name) is not str or type(data) is not bytes for name, data in documents.items()):
        raise TypeError("생산자 파일명과 JSON bytes가 필요합니다.")
    evidence = {name: read_document(data) for name, data in sorted(documents.items())}
    issues = []
    facts = {}
    unbound = set()
    seen = {}
    sources = {}
    writer_comparisons = {}
    summary = None
    aborted = False

    def issue(code, document=None, field=None, *, notes=None):
        """문서와 필드 위치를 붙여 검증 사유를 누적한다."""
        item = {"code": code, "document": document, "field": field}
        if notes is not None:
            item["notes"] = notes
        issues.append(item)

    for name, document in evidence.items():
        if name in SUMMARY_NAMES:
            if "value" not in document:
                issue("invalid_json", name)
                continue
            try:
                context = summary_context(document["value"], name)
            except InvalidResult as error:
                issue(str(error), name, error.field)
            else:
                if summary is None:
                    summary = context
                if name == "matrix-aborted.json":
                    aborted = True
                    issue("matrix_aborted", name, "reasons")
            continue
        identity = TRIAL_FILENAMES.get(name)
        if identity is None:
            issue("invalid_trial_filename", name)
            if "value" not in document:
                issue("invalid_json", name)
            continue
        key, expected_status = identity
        seen.setdefault(key, []).append((name, expected_status))
        if "value" not in document:
            issue("invalid_json", name)
            continue
        trial, problems = document["value"], set()
        try:
            trial_context(trial, key, expected_status)
            if expected_status == "failed":
                validate_failed(trial, key)
                issue("failed_trial", name, "reasons")
            else:
                facts[name] = trial_facts(trial, key, problems)
                sources.setdefault(key[0], []).append((name, trial["input_sha256"]))
                if key[-1] in ("gate-only", "combined"):
                    writer_comparisons.setdefault(key[0], []).append((name, trial["writer"]))
        except InvalidResult as error:
            issue(str(error), name, error.field, notes=error.notes)
        for problem in sorted(problems):
            issue(problem, name)

    for comparisons, code, field in ((sources, "input_digest_mismatch", "input_sha256"),
                                     (writer_comparisons, "writer_outputs_mismatch", "writer")):
        for entries in comparisons.values():
            if any(value != entries[0][1] for _, value in entries):
                for name, _ in entries:
                    issue(code, name, field)
                    unbound.add(name)
                    facts[name]["fits_diagnostic_caps"] = False
    for entries in seen.values():
        if len(entries) > 1:
            for name, _ in entries:
                issue("duplicate_trial", name)
                unbound.add(name)
                if name in facts:
                    facts[name]["fits_diagnostic_caps"] = False

    if len(SUMMARY_NAMES & evidence.keys()) > 1:
        issue("conflicting_matrix_summaries")
        unbound.update(facts)
        for fact in facts.values():
            fact["fits_diagnostic_caps"] = False
    if summary is None:
        issue("missing_matrix_summary")
    else:
        completed, failed = summary
        expected = dict.fromkeys(completed, "completed_private_trial")
        if failed is not None:
            expected[failed] = "failed"
        for key, status in expected.items():
            if not any(state == status for _, state in seen.get(key, ())):
                rows, repetition, mode = key
                issue("missing_trial", field=f"{rows}/{repetition}/{mode}/{status}")
        for key, entries in seen.items():
            for name, status in entries:
                if expected.get(key) != status:
                    issue("unexpected_trial", name)
                    unbound.add(name)
                    if name in facts:
                        facts[name]["fits_diagnostic_caps"] = False

    # 중복이나 행/내용 지문 모순이 있는 결과는 하한 계산에서 제외한다.
    eligible = [fact for name, fact in facts.items() if name not in unbound]
    elapsed = sum(fact["elapsed_ns"] for fact in eligible)
    if elapsed > TOTAL_NS:
        issue("total_time_budget_exceeded")
    disk = max((fact["observed_total_disk_high_water_bytes"] for fact in eligible), default=None)
    valid_partial_codes = {"missing_matrix_summary", "missing_trial", "matrix_aborted", "failed_trial"}
    if any(item["code"] not in valid_partial_codes for item in issues):
        status = "refused"
    elif aborted:
        status = "aborted"
    elif any(item["code"] == "failed_trial" for item in issues):
        status = "refused"
    elif issues:
        status = "partial"
    else:
        status = "complete"

    return {
        "input_provenance": SYNTHETIC_PROVENANCE,
        "actual_measurements": None,
        "source_context": {"schema": SCHEMA, "decision_sha256": R3_SHA256, "baseline_sha256": BASELINE_SHA256,
                           "versions": VERSIONS.copy()},
        "matrix_status": status,
        "issues": issues,
        "diagnostic_caps": {"batch_rows": BATCH_ROWS, "threads": THREADS, "memory_limit_percent": 50,
                            "rss_percent": 60, "trial_elapsed_ns": TRIAL_NS, "trial_output_bytes": TRIAL_BYTES,
                            "total_elapsed_ns": TOTAL_NS, "total_disk_bytes": TOTAL_BYTES,
                            "a3_proc_hwm_tolerance_bytes": HWM_TOLERANCE},
        "trial_facts": facts,
        "groups": grouped_facts(facts),
        "matrix_observation_bounds": {"elapsed_ns_lower_bound": elapsed if eligible else None,
                                      "disk_bytes_lower_bound": disk,
                                      "total_elapsed_ns": None, "total_disk_high_water_bytes": None},
        "operating_candidate": {"status": "pending_policy", "batch_rows": None,
                                "memory_limit_bytes": None, "output_limit_bytes": None},
        "policy_questions": [
            {"status": "pending", "code": "operating_batch_selection",
             "question": "단일 진단 batch 관측 외에 운영 배치 선택에 필요한 기준과 근거는 무엇인가?"},
            {"status": "pending", "code": "operating_memory_selection",
             "question": "DuckDB 설정과 프로세스 RSS 관측을 어떤 운영 메모리 정책에 연결할 것인가?"},
            {"status": "pending", "code": "operating_output_and_month_extrapolation",
             "question": "작업별 진단 출력·spill과 월 실행의 출력 상한 및 가용 공간 하한을 어떻게 연결할 것인가?"},
            {"status": "pending", "code": "matrix_total_and_provenance_evidence",
             "question": "요약에 없는 전체 사용량과 같은 실행에서 온 파일의 결속을 어떤 자료로 확인할 것인가?"},
            {"status": "pending", "code": "rss_contrast_interpretation",
             "question": "A3 허용 감소와 계수 차이에 가까운 모드 간 차이를 해석하려면 어떤 근거가 필요한가?"},
        ],
        "notes": [
            "합성 fixture 근거만 사용한다. complete는 제출된 결과 파일의 구조와 기록된 한도에 대한 상태다.",
            "전체 하한은 한 행렬에 속한다고 볼 수 있는 고유 trial의 시간 합과 디스크 관측의 최댓값이다.",
            "trial 여유는 기록된 관측으로 계산하며 준비·정리·보고서 저장을 포함한 전체 실측값은 비워 둔다.",
            "gate-only 준비 child는 trial 안전 관측에 포함하고 gate 측정 경계와 분리한다.",
            "RSS 계수 간 차이와 허용된 감소를 그대로 보존한다. A3 허용폭은 합성 진단에 한정된다.",
            "그룹 범위는 진단 한도 안의 반복 관측이며 부분 자료에서는 남은 반복만 나타낸다.",
        ],
        "documents": evidence,
    }

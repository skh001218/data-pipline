"""A6 launcher 권위 경계의 합성 시험. 새 승인 Git fixture는 사용하지 않는다."""

from contextlib import ExitStack
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest


WORKSPACE = Path(__file__).absolute().parents[1]
APPROVED = "afa99bdfc3ba30864c6a455b512aa34fb432bb7a"
KINDS = ("bootstrap", "activation")
COMMON = "scripts.resource_calibration_ledger"
ADAPTER = f"{COMMON}_cli"
SECRET = "synthetic-argument-must-not-appear"


def launcher_path(kind):
    return WORKSPACE / "scripts" / f"resource_calibration_ledger_{kind}_cli.py"


def run_launcher(kind, *args, script=None, python=sys.executable):
    return subprocess.run(
        [str(python), "-I", "-B", str(script or launcher_path(kind)), *args],
        cwd=WORKSPACE, capture_output=True, text=True, check=False,
    )


def arguments(kind, commit=APPROVED):
    args = ["--basis-attestation", "/synthetic/basis.json",
            "--basis-attestation-sha256", "a" * 64, "--approved-code-commit", commit]
    if kind == "activation":
        args += ["--verified-install", "/synthetic/verified.json",
                 "--verified-install-sha256", "b" * 64,
                 "--activation-decision-id", "VERI-LEDGER-ACT-20261120-001"]
    return args


def assert_failure(result, phase):
    assert result.returncode == 1, result.stderr
    assert result.stderr == ""
    assert SECRET not in result.stdout
    payload = json.loads(result.stdout)
    assert set(payload) == {"phase", "reason", "type"}
    assert payload["phase"] == phase


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("deviation", ["unknown", "missing", "duplicate", "commit", "flag-prefix"])
def test_cli_rejects_invalid_arguments_with_safe_json(kind, deviation):
    args = arguments(kind)
    if deviation == "unknown":
        args += ["--code-root", SECRET]
    elif deviation == "missing":
        args = args[:-2]
    elif deviation == "duplicate":
        args += ["--basis-attestation", SECRET]
    elif deviation == "commit":
        args[5] = SECRET
    else:
        args[0] = "--basis-attest"
    assert_failure(run_launcher(kind, *args), "arguments")


@pytest.fixture(params=KINDS)
def launcher(request):
    kind = request.param
    spec = spec_from_file_location(f"_a6_test_{kind}", launcher_path(kind))
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return kind, module


@pytest.fixture
def checkout(tmp_path, launcher):
    kind, module = launcher
    root = tmp_path / "삽입 공백" / "checkout"
    (root / "scripts").mkdir(parents=True)
    # fd 시험용 디렉터리만 만든다. Git 객체·설정·ref는 쓰지 않는다.
    (root / ".git").mkdir()
    (root.parent / ".git").mkdir()
    entry = root / "scripts" / launcher_path(kind).name
    entry.write_bytes(b"launcher snapshot\n")
    return root, entry


def test_checkout_retains_nearest_directory_and_snapshot(launcher, checkout):
    _, module = launcher
    root, entry = checkout
    with module._checkout(str(entry)) as (code_root, root_fd, git_fd, source):
        assert code_root == str(root)
        assert os.path.samestat(os.fstat(root_fd), root.stat())
        assert os.path.samestat(os.fstat(git_fd), (root / ".git").stat())
        assert source == b"launcher snapshot\n"


@pytest.mark.parametrize("variant", ["relative", "empty", "dot", "dotdot", "trailing",
                                     "alias", "final-link", "identity", "fifo", "main-file"])
def test_checkout_rejects_invalid_lexical_or_fd_binding(launcher, checkout, monkeypatch, variant):
    _, module = launcher
    root, entry = checkout
    raw = str(entry)
    if variant == "relative":
        raw = str(entry.relative_to(root))
    elif variant == "empty":
        raw = raw.replace("/scripts/", "//scripts/")
    elif variant == "dot":
        raw = raw.replace("/scripts/", "/./scripts/")
    elif variant == "dotdot":
        raw = raw.replace("/scripts/", "/alias/../scripts/")
    elif variant == "trailing":
        raw += "/"
    elif variant == "alias":
        alias = root.parent / "alias"
        alias.symlink_to(root, target_is_directory=True)
        raw = str(alias / "scripts" / entry.name)
    elif variant == "final-link":
        other = entry.with_name("actual.py")
        entry.rename(other)
        entry.symlink_to(other)
    elif variant == "identity":
        real_stat = os.stat

        def changed_identity(path, *args, **kwargs):
            if path == raw:
                return root.stat()
            return real_stat(path, *args, **kwargs)

        monkeypatch.setattr(module.os, "stat", changed_identity)
    elif variant == "fifo":
        entry.unlink()
        os.mkfifo(entry)
    else:
        with pytest.raises(ValueError):
            with module._checkout(raw, main_file=raw + ".different"):
                pytest.fail("기동 파일 비교 전에 수락했다")
        return
    with pytest.raises((ValueError, OSError)):
        with module._checkout(raw):
            pytest.fail("잘못된 launcher 경로를 수락했다")


def test_source_snapshot_rejects_symlink(launcher, checkout):
    _, module = launcher
    root, entry = checkout
    helper = root / "scripts" / "helper.py"
    helper.symlink_to(entry)
    with module._checkout(str(entry)) as (_, root_fd, _, _):
        with pytest.raises(OSError):
            module._source_bytes(root_fd, "scripts/helper.py")


def test_missing_repository_is_rejected_by_actual_cli(launcher, tmp_path):
    kind, _ = launcher
    entry = tmp_path / launcher_path(kind).name
    entry.write_bytes(launcher_path(kind).read_bytes())
    assert_failure(run_launcher(kind, *arguments(kind), script=entry), "checkout")


def test_actual_cli_uses_original_path_components(launcher, checkout):
    kind, _ = launcher
    _, entry = checkout
    entry.write_bytes(launcher_path(kind).read_bytes())
    raw = str(entry).replace("/scripts/", "/./scripts/")
    assert_failure(run_launcher(kind, *arguments(kind), script=raw), "checkout")


def test_actual_cli_rejects_unreadable_git_authority(launcher, checkout):
    kind, _ = launcher
    _, entry = checkout
    entry.write_bytes(launcher_path(kind).read_bytes())
    assert_failure(run_launcher(kind, *arguments(kind), script=entry), "authority")


def test_git_fixed_readonly_invocation_and_environment(launcher, checkout, monkeypatch):
    _, module = launcher
    root, _ = checkout
    monkeypatch.setenv("GIT_DIR", "/synthetic/unrelated.git")
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_REPLACE_REF_BASE", "refs/alternate/")
    with ExitStack() as stack:
        home = stack.enter_context(module.tempfile.TemporaryDirectory())
        env = module._git_environment(home)
        assert not list(Path(env["HOME"]).iterdir())
        assert {name: value for name, value in env.items() if name.startswith("GIT_")} == {
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": "/dev/null",
            "GIT_NO_REPLACE_OBJECTS": "1",
            "GIT_NO_LAZY_FETCH": "1",
            "GIT_ALLOW_PROTOCOL": "",
        }
        calls = []

        def query(argv, **kwargs):
            calls.append((argv, kwargs))
            return SimpleNamespace(stdout=b"raw\x00blob\xff\n")

        monkeypatch.setattr(module.subprocess, "run", query)
        assert module._git_query(str(root), env, "cat-file", "blob", f"{APPROVED}:script") == (
            b"raw\x00blob\xff\n"
        )
    [(argv, kwargs)] = calls
    assert argv[1:] == [
        "--no-replace-objects", f"--git-dir={root}/.git", f"--work-tree={root}",
        "cat-file", "blob", f"{APPROVED}:script",
    ]
    assert kwargs["env"] is env
    assert kwargs["stdin"] == subprocess.DEVNULL
    assert kwargs["stderr"] == subprocess.PIPE
    assert kwargs["check"] is True


def test_real_git_rejects_empty_git_directory(launcher, checkout):
    _, module = launcher
    root, _ = checkout
    with module.tempfile.TemporaryDirectory() as home:
        with pytest.raises(subprocess.CalledProcessError):
            module._git_query(str(root), module._git_environment(home), "rev-parse", "--verify", "HEAD")


@pytest.mark.parametrize("metadata", ["objects/info/alternates", "info/grafts", "refs/replace", "commondir"])
def test_git_metadata_rejects_no_follow_presence(launcher, tmp_path, metadata):
    _, module = launcher
    marker = tmp_path / "metadata" / metadata
    marker.parent.mkdir(parents=True)
    # 저장소 밖 합성 트리에서 메타데이터 이름의 fd 존재 판정만 시험한다.
    marker.symlink_to(tmp_path / "missing")
    git_fd = os.open(tmp_path / "metadata", os.O_RDONLY | os.O_DIRECTORY)
    try:
        with pytest.raises(ValueError):
            module._check_git_metadata(git_fd)
    finally:
        os.close(git_fd)

@pytest.mark.parametrize("deviation", ["head", "packed-replace"])
def test_git_response_boundary_rejects_before_object_read(launcher, checkout, monkeypatch, deviation):
    _, module = launcher
    _, entry = checkout
    commands = []

    def query(_root, _env, *args):
        commands.append(args[0])
        if args[0] == "for-each-ref":
            assert args[-1] == "refs/replace/"
            return b"refs/replace/" + APPROVED.encode() + b"\n" if deviation == "packed-replace" else b""
        assert args == ("rev-parse", "--verify", "HEAD")
        return b"0" * 40 + b"\n"

    monkeypatch.setattr(module, "_git_query", query)
    with module._checkout(str(entry)) as (code_root, root_fd, git_fd, source):
        with pytest.raises(ValueError):
            module._verified_sources(code_root, root_fd, git_fd, source, APPROVED)
    assert commands == (["for-each-ref"] if deviation == "packed-replace" else ["for-each-ref", "rev-parse"])


# Git의 빈 blob ID는 고정 알려진 값이다. 아래 시험은 단일 응답 경계만 사용한다.
_EMPTY_BLOB = "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"
_EMPTY_BATCH_RESPONSE = _EMPTY_BLOB.encode() + b" blob 0\n\n"


@pytest.mark.parametrize(("deviation", "response"), [
    ("wrong-type", _EMPTY_BATCH_RESPONSE.replace(b" blob ", b" tree ")),
    ("wrong-size", _EMPTY_BATCH_RESPONSE.replace(b" 0\n", b" 1\n")),
    ("wrong-oid", APPROVED.encode() + b" blob 0\n\n"),
    ("wrong-content-id", _EMPTY_BLOB.encode() + b" blob 1\nX\n"),
    ("missing", _EMPTY_BLOB.encode() + b" missing\n"),
    ("missing-final-delimiter", _EMPTY_BATCH_RESPONSE[:-1]),
    ("extra-frame", _EMPTY_BATCH_RESPONSE + _EMPTY_BATCH_RESPONSE),
])
def test_authenticate_rejects_bad_single_batch_response(launcher, monkeypatch, deviation, response):
    _, module = launcher

    def query(_root, _env, *args, input_bytes):
        assert args == ("cat-file", "--batch")
        assert input_bytes == _EMPTY_BLOB.encode() + b"\n"
        return response

    monkeypatch.setattr(module, "_git_query", query)
    with pytest.raises(ValueError):
        module._authenticated_object("/synthetic", {}, _EMPTY_BLOB, b"blob")


def test_authenticate_accepts_known_single_blob_response(launcher, monkeypatch):
    _, module = launcher
    calls = []

    def invoke(argv, **kwargs):
        calls.append((argv, kwargs))
        return SimpleNamespace(stdout=_EMPTY_BATCH_RESPONSE)

    monkeypatch.setattr(module.subprocess, "run", invoke)
    assert module._authenticated_object("/synthetic", {}, _EMPTY_BLOB, b"blob") == b""
    [(argv, kwargs)] = calls
    assert argv[-2:] == ["cat-file", "--batch"]
    assert kwargs["input"] == _EMPTY_BLOB.encode() + b"\n"
    assert kwargs["stdin"] is None


@pytest.mark.parametrize("deviation", ["truncated-id", "duplicate-name", "missing-delimiter", "nested-name"])
def test_tree_parser_rejects_ambiguous_or_truncated_entries(launcher, deviation):
    _, module = launcher
    child = b"40000 scripts\0" + bytes.fromhex(_EMPTY_BLOB)
    bad = {
        "truncated-id": child[:-1],
        "duplicate-name": child + child,
        "missing-delimiter": child.replace(b"\0", b" ", 1),
        "nested-name": child.replace(b" scripts\0", b" sub/scripts\0"),
    }[deviation]
    with pytest.raises(ValueError):
        module._tree_entries(bad)


_REGISTRY_PROBE = """
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys
from types import ModuleType

entry, root = map(Path, sys.argv[1:3])
spec = spec_from_file_location("_a6_cold_probe", entry)
launcher = module_from_spec(spec)
spec.loader.exec_module(launcher)
common_name = "scripts.resource_calibration_ledger"
adapter_name = common_name + "_cli"
buffers = dict.fromkeys(launcher._REQUIRED_FILES, b"")
common_file, adapter_file = launcher._REQUIRED_FILES[1], launcher._REQUIRED_FILES[-1]
"""


def run_registry_probe(launcher, checkout, body, *args):
    """pytest cache와 별개인 새 인터프리터에서 snapshot 경계만 실행한다."""
    kind, _ = launcher
    root, _ = checkout
    return subprocess.run(
        [sys.executable, "-I", "-B", "-c", _REGISTRY_PROBE + body,
         str(launcher_path(kind)), str(root), *args],
        cwd=WORKSPACE, capture_output=True, text=True, check=False,
    )


def assert_probe_passed(result):
    assert result.returncode == 0, result.stderr
    assert result.stderr == ""


def test_snapshot_registry_uses_given_bytes_and_empty_parent_path(launcher, checkout):
    assert_probe_passed(run_registry_probe(launcher, checkout, r"""
(root / "scripts/__init__.py").write_text("raise RuntimeError('disk package')")
(root / common_file).write_text("raise RuntimeError('stale disk module')")
before = sys.path[:]
buffers[common_file] = b"value = 17"
buffers[adapter_file] = bytes(
    "from scripts import resource_calibration_ledger as common\n"
    "import json\n"
    "from importlib import import_module\n"
    "dynamic_json = import_module('json')\n"
    "dynamic_calendar = import_module('calendar')\n"
    "value = common.value", "utf-8",
)
with launcher._snapshot_modules(str(root), buffers) as adapter:
    assert adapter.value == 17
    assert adapter is sys.modules[adapter_name]
    assert adapter.json is adapter.dynamic_json is sys.modules["json"]
    assert adapter.dynamic_calendar is sys.modules["calendar"]
    assert tuple(sys.modules["scripts"].__path__) == ()
    assert sys.modules["scripts"].__spec__.submodule_search_locations == ()
    assert sys.path == before
assert "scripts" not in sys.modules and adapter_name not in sys.modules
"""))


@pytest.mark.parametrize("cached_name", ["scripts", COMMON, ADAPTER, "scripts.unlisted", "other_project"])
def test_registry_rejects_preloaded_names(launcher, checkout, cached_name):
    assert_probe_passed(run_registry_probe(launcher, checkout, r"""
cached_name = sys.argv[3]
preloaded = ModuleType(cached_name)
preloaded.__file__ = str((root if cached_name == "other_project" else root.parent) / "external.py")
assert cached_name not in sys.modules
sys.modules[cached_name] = preloaded
try:
    with launcher._snapshot_modules(str(root), buffers):
        raise AssertionError("사전 로드된 모듈을 수락했다")
except ValueError:
    pass
assert sys.modules[cached_name] is preloaded
""", cached_name))


@pytest.mark.parametrize("origin", ["outside-checkout", "no-origin"])
def test_registry_rejects_importlib_cache_hit_without_removing_module(launcher, checkout, origin):
    assert_probe_passed(run_registry_probe(launcher, checkout, r"""
name = "a6_cached_foreign"
preloaded = ModuleType(name)
preloaded.marker = "foreign cache hit"
if sys.argv[3] == "outside-checkout":
    preloaded.__file__ = str(root.parent / "external.py")
assert name not in sys.modules
sys.modules[name] = preloaded
buffers[adapter_file] = b"from importlib import import_module\nfound = import_module('a6_cached_foreign')"
try:
    with launcher._snapshot_modules(str(root), buffers) as adapter:
        assert adapter.found is preloaded
        raise AssertionError("importlib cache hit으로 비stdlib 객체를 수락했다")
except ValueError:
    pass
assert sys.modules[name] is preloaded
""", origin))


@pytest.mark.parametrize("attempt", [
    "from scripts import unlisted",
    "import unlisted",
    "from importlib import import_module\nimport_module('scripts.unlisted')",
    "from importlib import import_module\nimport_module('unlisted')",
])
def test_registry_rejects_import_fallback(launcher, checkout, attempt):
    assert_probe_passed(run_registry_probe(launcher, checkout, r"""
sys.path.insert(0, str(root))
(root / "unlisted.py").write_text("raise AssertionError('executed external file')")
(root / "scripts/unlisted.py").write_text("raise AssertionError('executed unlisted file')")
buffers[adapter_file] = sys.argv[3].encode()
try:
    with launcher._snapshot_modules(str(root), buffers):
        raise AssertionError("허용 목록 밖 프로젝트가 import됐다")
except ImportError:
    pass
""", attempt))


@pytest.mark.parametrize("origin", ["inside-checkout", "outside-checkout", "no-origin"])
@pytest.mark.parametrize("when", ["module-load", "adapter-body"])
def test_registry_rejects_new_foreign_cache_entries(launcher, checkout, origin, when):
    assert_probe_passed(run_registry_probe(launcher, checkout, r"""
origin, when = sys.argv[3:5]
name = "a6_new_foreign"
snippet = (
    "import sys\nfrom types import ModuleType\n"
    "cache_entry = ModuleType('a6_new_foreign')\n"
    "sys.modules['a6_new_foreign'] = cache_entry\n"
)
if origin != "no-origin":
    directory = root if origin == "inside-checkout" else root.parent
    snippet += f"cache_entry.__file__ = {str(directory / 'foreign.py')!r}\n"
if when == "module-load":
    buffers[adapter_file] = snippet.encode()
try:
    with launcher._snapshot_modules(str(root), buffers) as adapter:
        if when == "adapter-body":
            exec(snippet, vars(adapter))
except ValueError:
    pass
else:
    raise AssertionError("새 비stdlib cache를 수락했다")
assert sys.modules[name].__name__ == name
""", origin, when))


def test_adapter_boundary_passes_only_agreed_arguments(launcher, checkout):
    kind, module = launcher
    root, _ = checkout
    options = module._parse_arguments(arguments(kind))
    calls = []

    def boundary(*args):
        calls.append(args)
        return {"status": "installed_unverified"} if kind == "bootstrap" else {
            "status": "issued", "receipt_eligible": True,
        }

    adapter = SimpleNamespace(**{f"{kind}_command": boundary})
    if kind == "bootstrap":
        result = module._dispatch(adapter, str(root), options, b"abc")
    else:
        result = module._dispatch(adapter, str(root), options)
    if kind == "bootstrap":
        assert calls == [(str(root), "/synthetic/basis.json", "a" * 64, {
            "path": module._REQUIRED_FILES[0],
            "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            "git_commit": APPROVED,
        })]
    else:
        assert calls == [(str(root), "/synthetic/basis.json", "a" * 64,
                          "/synthetic/verified.json", "b" * 64, "VERI-LEDGER-ACT-20261120-001")]
    assert module._result_payload(result)[0] == 0


def test_result_uses_fixed_failure_fields(launcher):
    kind, module = launcher
    ineligible = {"status": "activation_issue_unknown", "receipt_eligible": False} if kind == "activation" else {
        "status": "install_attempted_unknown",
    }
    code, payload = module._result_payload({
        **ineligible, "phase": SECRET, "reason": SECRET, "error_type": SECRET, "path": SECRET,
    })
    assert code == 1
    assert set(payload) == {"phase", "reason", "type"}
    assert SECRET not in json.dumps(payload)


def test_snapshot_registry_rejects_parent_binding_substitution(launcher, checkout):
    assert_probe_passed(run_registry_probe(launcher, checkout, r"""
buffers[common_file] = (
    b"import scripts\nfrom types import ModuleType\n"
    b"scripts.resource_calibration_ledger = ModuleType('external')"
)
try:
    with launcher._snapshot_modules(str(root), buffers):
        raise AssertionError("검증 등록과 다른 scripts 속성을 수락했다")
except ValueError:
    pass
"""))


def test_snapshot_registry_executes_existing_five_module_import_closure(launcher, checkout):
    # 실제 모듈의 import 계약만 시험한다. Git 판정에 연결하지 않는다.
    assert_probe_passed(run_registry_probe(launcher, checkout, r"""
workspace = entry.parents[1]
buffers[adapter_file] = b"from scripts import resource_calibration_ledger_operator"
for relative in launcher._REQUIRED_FILES[1:-1]:
    buffers[relative] = (workspace / relative).read_bytes()
with launcher._snapshot_modules(str(root), buffers):
    for suffix in ("", "_bootstrap", "_activation", "_loader", "_operator"):
        assert sys.modules[common_name + suffix].__file__.startswith(str(root) + "/")
"""))


@pytest.fixture(scope="module")
def python_with_site_preload(tmp_path_factory):
    """새 합성 venv의 site .pth에서 비stdlib 모듈 하나를 사전 로드한다."""
    environment = tmp_path_factory.mktemp("a6-cache-venv") / "venv"
    result = subprocess.run(
        [sys.executable, "-I", "-B", "-m", "venv", "--without-pip", str(environment)],
        capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stderr
    [packages] = environment.glob("lib/python*/site-packages")
    (packages / "a6_public_cached_foreign.py").write_text("marker = 'synthetic-site-preload'\n")
    (packages / "a6_public_preload.pth").write_text("import a6_public_cached_foreign\n")
    return environment / "bin/python"


@pytest.mark.parametrize("kind", KINDS)
def test_actual_cli_rejects_site_preload_before_checkout(kind, python_with_site_preload, tmp_path):
    """공개 기동에서 repository 접근보다 먼저 cache 충돌이 거부되어야 한다."""
    entry = tmp_path / launcher_path(kind).name
    entry.write_bytes(launcher_path(kind).read_bytes())
    result = run_launcher(kind, *arguments(kind), script=entry, python=python_with_site_preload)
    assert_failure(result, "modules")
    assert json.loads(result.stdout)["reason"] == "module_cache_conflict"


def test_git_does_not_follow_replaced_checkout_path(launcher, checkout):
    _, module = launcher
    root, entry = checkout
    with module._checkout(str(entry)) as (code_root, root_fd, git_fd, source):
        root.rename(root.with_name("moved"))
        root.mkdir()
        (root / ".git").mkdir()
        with pytest.raises(ValueError):
            module._verified_sources(code_root, root_fd, git_fd, source, APPROVED)


@pytest.mark.parametrize("receipt_eligible", [None, False, 1, "true"])
def test_activation_issued_without_boolean_true_is_failure(receipt_eligible):
    spec = spec_from_file_location("_a6_test_activation", launcher_path("activation"))
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module._result_payload({"status": "issued", "receipt_eligible": receipt_eligible}) == (
        1, {"phase": "adapter", "reason": "activation_failed", "type": "AdapterError"},
    )

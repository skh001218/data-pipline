"""운영자 launcher의 cold import 제한을 독립 합성 프로세스에서 검증한다."""

from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import venv

import pytest


_BASE = Path(__file__).resolve().parents[1]
_LAUNCHERS = ("bootstrap", "activation")
_EXTERNAL_NAME = "a6_import_contract_external"
_REGISTRY = {
    "scripts",
    "scripts.resource_calibration_ledger",
    "scripts.resource_calibration_ledger_bootstrap",
    "scripts.resource_calibration_ledger_activation",
    "scripts.resource_calibration_ledger_loader",
    "scripts.resource_calibration_ledger_operator",
    "scripts.resource_calibration_ledger_cli",
}
_CHILD = r"""
import importlib
from importlib.machinery import ModuleSpec
import json
from pathlib import Path
import sys
from types import ModuleType

launcher, root, outside = map(Path, sys.argv[1:4])
action, shape, external_name = sys.argv[4:7]
registry = set(json.loads(sys.argv[7]))
scope = {"__name__": "_a6_import_contract", "__file__": str(launcher)}
# 실제 launcher 함수를 실행하되 private 시험은 main/Git 권위 경계를 호출하지 않는다.
exec(compile(launcher.read_bytes(), str(launcher), "exec"), scope)
required = scope["_REQUIRED_FILES"]
sources = {name: (launcher.parents[1] / name).read_bytes() for name in required[1:-1]}
original = ModuleType(external_name)
original.token = object()
if shape == "file":
    original.__file__ = str(outside / "external.py")
    original.__spec__ = ModuleSpec(external_name, loader=None, origin=original.__file__)
elif shape == "namespace":
    original.__path__ = (str(outside),)
    original.__spec__ = ModuleSpec(external_name, loader=None, is_package=True)
    original.__spec__.submodule_search_locations = original.__path__

stdlib = {name: sys.modules[name] for name in ("json", "importlib", "pathlib")}
if action in {"ordinary", "dynamic"}:
    assert external_name not in sys.modules
    sys.modules[external_name] = original
    adapter_source = (
        f"import {external_name} as seen\n"
        if action == "ordinary"
        else f"from importlib import import_module\nseen = import_module({external_name!r})\n"
    )
elif action in {"new_at_load", "new_during_use"}:
    adapter_source = (
        "import sys\nfrom types import ModuleType\n"
        f"external = ModuleType({external_name!r})\n"
        f"def register():\n    sys.modules[{external_name!r}] = external\n"
    )
    if action == "new_at_load":
        adapter_source += "register()\n"
else:
    adapter_source = (
        "import json, pathlib\nfrom importlib import import_module\n"
        "from scripts import resource_calibration_ledger as common\n"
        "from scripts import resource_calibration_ledger_loader as loader\n"
        "direct = json\ndynamic = import_module('pathlib')\n"
        "project_dynamic = import_module('scripts.resource_calibration_ledger')\n"
    )
sources[required[-1]] = adapter_source.encode()
rejected, saw_external, closure, loaded = False, False, False, False
try:
    with scope["_snapshot_modules"](str(root), sources) as adapter:
        loaded = True
        if action in {"ordinary", "dynamic"}:
            saw_external = adapter.seen is original
        elif action == "new_during_use":
            adapter.register()
        elif action == "stdlib":
            names = {name for name in sys.modules if name == "scripts" or name.startswith("scripts.")}
            package = sys.modules["scripts"]
            closure = (
                names == registry and list(package.__path__) == []
                and list(package.__spec__.submodule_search_locations) == []
                and all(getattr(package, name.rpartition(".")[2]) is sys.modules[name]
                        for name in names - {"scripts"})
                and adapter.loader.common is adapter.common is adapter.project_dynamic
                and adapter.direct is stdlib["json"] and adapter.dynamic is stdlib["pathlib"]
            )
except (ImportError, ValueError):
    rejected = True
print(json.dumps({
    "rejected": rejected, "seen_external": saw_external, "loaded": loaded, "closure": closure,
    "external_unchanged": sys.modules.get(external_name) is original,
    "stdlib_unchanged": all(sys.modules.get(name) is module for name, module in stdlib.items()),
    "registry_removed": registry.isdisjoint(sys.modules),
}))
"""


def _launcher(kind):
    """시험이 수집된 작업본의 실제 launcher 경로를 고정한다."""
    return _BASE / "scripts" / f"resource_calibration_ledger_{kind}_cli.py"


def _isolated_env(tmp_path):
    """fixture 경로의 새 HOME과 TMPDIR만 자식에 지정한다."""
    home, temporary = tmp_path / "home", tmp_path / "temp"
    home.mkdir(mode=0o700)
    temporary.mkdir(mode=0o700)
    return {**os.environ, "HOME": str(home), "TMPDIR": str(temporary), "PYTHONDONTWRITEBYTECODE": "1"}


def _private_probe(kind, action, shape, tmp_path):
    """site와 pytest cache가 없는 cold 자식에서 실제 registry 경계만 호출한다."""
    checkout, external = tmp_path / "checkout", tmp_path / "outside"
    checkout.mkdir()
    external.mkdir()
    (external / "external.py").write_text("# 격리된 합성 모듈 origin\n", encoding="utf-8")
    completed = subprocess.run(
        [sys.executable, "-I", "-S", "-B", "-c", _CHILD, str(_launcher(kind)), str(checkout),
         str(external), action, shape, _EXTERNAL_NAME, json.dumps(sorted(_REGISTRY))],
        cwd=tmp_path, env=_isolated_env(tmp_path), capture_output=True, text=True, timeout=20,
    )
    assert completed.returncode == 0, completed.stderr
    assert not completed.stderr
    return json.loads(completed.stdout)


@pytest.mark.parametrize("kind", _LAUNCHERS)
@pytest.mark.parametrize("shape", ["file", "originless", "namespace"])
@pytest.mark.parametrize("action", ["ordinary", "dynamic"])
def test_preexisting_external_cache_is_rejected_and_preserved(kind, action, shape, tmp_path):
    """일반 import나 importlib cache hit 모두 외부 객체를 노출하지 않고 거부한다."""
    observed = _private_probe(kind, action, shape, tmp_path)
    assert observed["external_unchanged"] and observed["stdlib_unchanged"], observed
    assert observed["registry_removed"], observed
    assert observed["rejected"] and not observed["seen_external"], observed


@pytest.mark.parametrize("kind", _LAUNCHERS)
@pytest.mark.parametrize("action", ["new_at_load", "new_during_use"])
def test_snapshot_rejects_new_unregistered_cache_entries(kind, action, tmp_path):
    """파일 origin 없는 새 외부 cache가 등록형 closure 검사를 통과하지 못한다."""
    observed = _private_probe(kind, action, "originless", tmp_path)
    assert observed["rejected"], observed
    assert observed["registry_removed"] and observed["stdlib_unchanged"], observed


@pytest.mark.parametrize("kind", _LAUNCHERS)
def test_snapshot_allows_stdlib_cache_hits_and_exact_registry(kind, tmp_path):
    """기존 표준 모듈과 등록된 여섯 모듈은 객체 동일성을 유지한다."""
    observed = _private_probe(kind, "stdlib", "originless", tmp_path)
    assert observed == {
        "rejected": False, "loaded": True, "seen_external": False, "closure": True,
        "external_unchanged": False, "stdlib_unchanged": True, "registry_removed": True,
    }


@pytest.mark.parametrize("kind", _LAUNCHERS)
def test_public_isolated_launch_rejects_site_preload_before_checkout(kind, tmp_path):
    """새 venv의 .pth preload를 실제 공개 argv에서 거부하며 cache 객체를 보존한다."""
    environment = _isolated_env(tmp_path)
    venv_dir = tmp_path / "venv"
    venv.EnvBuilder(with_pip=False, symlinks=True).create(venv_dir)
    library = venv_dir / "lib" / f"python{sys.version_info.major}.{sys.version_info.minor}" / "site-packages"
    assert library.is_dir()
    observed = tmp_path / "site-preload-observation.json"
    (library / f"{_EXTERNAL_NAME}.py").write_text(
        "import atexit, json, sys\n"
        "from pathlib import Path\n"
        "_original = sys.modules[__name__]\n"
        "_children = []\n"
        "def observe(event, arguments):\n"
        "    if event == 'subprocess.Popen':\n"
        "        _children.append(event)\n"
        "sys.addaudithook(observe)\n"
        "def report():\n"
        f"    Path({str(observed)!r}).write_text(json.dumps({{\n"
        "        'same_external': sys.modules.get(__name__) is _original,\n"
        "        'child_calls': _children, 'isolated': bool(sys.flags.isolated),\n"
        "        'no_bytecode': bool(sys.flags.dont_write_bytecode)}), encoding='utf-8')\n"
        "atexit.register(report)\n",
        encoding="utf-8",
    )
    (library / "a6-import-contract.pth").write_text(f"import {_EXTERNAL_NAME}\n", encoding="utf-8")

    script = tmp_path / _launcher(kind).name
    source = _launcher(kind).read_bytes()
    script.write_bytes(source)
    digest = sha256(source).hexdigest()
    arguments = [
        "--basis-attestation", str(tmp_path / "unused-basis.json"),
        "--basis-attestation-sha256", "a" * 64,
        "--approved-code-commit", "b" * 40,
    ]
    if kind == "activation":
        arguments += [
            "--verified-install", str(tmp_path / "unused-install.json"),
            "--verified-install-sha256", "c" * 64,
            "--activation-decision-id", "VERI-LEDGER-ACT-20261120-001",
        ]
    completed = subprocess.run(
        [str(venv_dir / "bin" / "python"), "-I", "-B", str(script), *arguments],
        cwd=tmp_path, env=environment, capture_output=True, text=True, timeout=20,
    )
    assert completed.returncode == 1 and not completed.stderr
    assert json.loads(observed.read_bytes()) == {
        "same_external": True, "child_calls": [], "isolated": True, "no_bytecode": True,
    }
    assert sha256(script.read_bytes()).hexdigest() == digest
    # Git fixture가 없는 모델이라 old에서는 checkout 단계까지 진행해 계약이 실패한다.
    assert json.loads(completed.stdout) == {
        "phase": "modules", "reason": "module_cache_conflict", "type": "LauncherError",
    }

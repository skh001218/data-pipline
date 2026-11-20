"""A6 r3 운영자 CLI 기동 진입점."""

import builtins
from contextlib import ExitStack, contextmanager
from hashlib import sha1, sha256
from importlib.machinery import ModuleSpec
from importlib.util import resolve_name
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from types import ModuleType


_FLAGS = (
    "--basis-attestation",
    "--basis-attestation-sha256",
    "--approved-code-commit",
)


_PROJECT_MODULES = (
    "scripts.resource_calibration_ledger",
    "scripts.resource_calibration_ledger_bootstrap",
    "scripts.resource_calibration_ledger_activation",
    "scripts.resource_calibration_ledger_loader",
    "scripts.resource_calibration_ledger_operator",
    "scripts.resource_calibration_ledger_cli",
)
_REQUIRED_FILES = (
    "scripts/resource_calibration_ledger_bootstrap_cli.py",
    *(name.replace(".", "/") + ".py" for name in _PROJECT_MODULES),
)
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE_FLAGS = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW


def _open_fd(stack, path, flags, *, directory_fd=None):
    """획득한 fd의 종료를 예약하고 호출자에 넘긴다."""
    fd = os.open(path, flags, dir_fd=directory_fd)
    stack.callback(os.close, fd)
    return fd


def _read_regular(fd):
    """FIFO 등 특수 파일을 거부하고 이미 확보한 fd만 읽는다."""
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        raise ValueError
    with open(fd, "rb", closefd=False) as stream:
        return stream.read()


@contextmanager
def _checkout(raw_path, *, main_file=None):
    """기동 문자열 그대로 /부터 열고 가장 가까운 .git 디렉터리를 찾는다."""
    parts = raw_path.split("/")
    if parts[0] != "" or any(part in ("", ".", "..") for part in parts[1:]):
        raise ValueError
    if main_file is not None and raw_path != main_file:
        raise ValueError
    with ExitStack() as stack:
        directories = [_open_fd(stack, "/", _DIRECTORY_FLAGS)]
        for part in parts[1:-1]:
            directories.append(_open_fd(stack, part, _DIRECTORY_FLAGS, directory_fd=directories[-1]))
        launcher_fd = _open_fd(stack, parts[-1], _FILE_FLAGS, directory_fd=directories[-1])
        # A6 L1: 이 비교는 현재 열린 fd와 현재 pathname을 결속한다.
        # 과거 Python이 열었던 fd를 증명할 수 없으며, 기동 신뢰는 Veri의 사전 SHA 확인에서 온다.
        # 같은 UID의 동시 변경을 원자적으로 막는 단계는 아니다.
        if not os.path.samestat(os.fstat(launcher_fd), os.stat(raw_path)):
            raise ValueError
        for depth, root_fd in reversed(tuple(enumerate(directories))):
            try:
                git_fd = _open_fd(stack, ".git", _DIRECTORY_FLAGS, directory_fd=root_fd)
            except FileNotFoundError:
                continue
            if "/".join(parts[depth + 1 :]) != _REQUIRED_FILES[0]:
                raise ValueError
            code_root = "/".join(parts[: depth + 1]) or "/"
            yield code_root, root_fd, git_fd, _read_regular(launcher_fd)
            return
        raise ValueError


def _source_bytes(root_fd, relative):
    """승인 파일의 각 성분을 code_root fd 기준으로 열어 한 번 읽는다."""
    *directories, filename = relative.split("/")
    with ExitStack() as stack:
        directory_fd = root_fd
        for name in directories:
            directory_fd = _open_fd(stack, name, _DIRECTORY_FLAGS, directory_fd=directory_fd)
        return _read_regular(_open_fd(stack, filename, _FILE_FLAGS, directory_fd=directory_fd))


def _git_environment(home):
    """Git 설정/객체 교체의 외부 입력과 지연 fetch를 차단한다."""
    return {
        "PATH": os.defpath,
        "LC_ALL": "C",
        "HOME": home,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_NO_REPLACE_OBJECTS": "1",
        "GIT_NO_LAZY_FETCH": "1",
        "GIT_ALLOW_PROTOCOL": "",
    }


def _git_query(code_root, environment, *args, input_bytes=None):
    """고정한 저장소에 읽기 전용 Git 명령을 보내고 원시 stdout을 반환한다."""
    executable = shutil.which("git", path=os.defpath)
    if executable is None:
        raise FileNotFoundError
    return subprocess.run(
        [executable, "--no-replace-objects", f"--git-dir={os.path.join(code_root, '.git')}",
         f"--work-tree={code_root}", *args],
        cwd=code_root, env=environment, input=input_bytes,
        stdin=subprocess.DEVNULL if input_bytes is None else None,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True,
    ).stdout


def _check_git_metadata(git_fd):
    """대체 경로, graft, loose replace 흔적의 존재를 fd 기준으로 거부한다."""
    # commondir가 있으면 Git이 이 fd에서 검사한 위치 밖의 메타데이터를 읽을 수 있다.
    for relative in ("commondir", "objects/info/alternates", "info/grafts", "refs/replace"):
        *directories, filename = relative.split("/")
        with ExitStack() as stack:
            directory_fd = git_fd
            try:
                for name in directories:
                    directory_fd = _open_fd(stack, name, _DIRECTORY_FLAGS, directory_fd=directory_fd)
                os.stat(filename, dir_fd=directory_fd, follow_symlinks=False)
            except FileNotFoundError:
                continue
            raise ValueError


def _check_checkout_binding(code_root, root_fd, git_fd):
    """Git에 넘길 pathname이 현재 확보한 root 및 .git fd와 동일한지 확인한다."""
    for path, fd in ((code_root, root_fd), (os.path.join(code_root, ".git"), git_fd)):
        if not os.path.samestat(os.stat(path, follow_symlinks=False), os.fstat(fd)):
            raise ValueError


def _authenticated_object(code_root, environment, oid, kind):
    """batch 응답의 타입·길이와 Git의 원시 내용 ID를 바이트로 대조한다."""
    requested = oid.encode("ascii")
    header, separator, framed = _git_query(
        code_root, environment, "cat-file", "--batch", input_bytes=requested + b"\n",
    ).partition(b"\n")
    if not separator or not framed.endswith(b"\n"):
        raise ValueError
    contents = framed[:-1]
    object_header = kind + b" " + str(len(contents)).encode("ascii")
    if header != requested + b" " + object_header:
        raise ValueError
    if sha1(object_header + b"\0" + contents).hexdigest() != oid:
        raise ValueError
    return contents


def _tree_entries(contents):
    """검증된 raw tree에서 mode, 이름, 20바이트 child ID를 분리한다."""
    entries = {}
    start = 0
    while start < len(contents):
        end = contents.find(b"\0", start)
        next_entry = end + 21
        if end < 0 or next_entry > len(contents):
            raise ValueError
        mode, separator, name = contents[start:end].partition(b" ")
        if not separator or not mode or not name or b"/" in name or name in entries:
            raise ValueError
        entries[name] = (mode, contents[end + 1 : next_entry].hex())
        start = next_entry
    return entries


def _verified_sources(code_root, root_fd, git_fd, launcher_source, approved):
    """승인 commit부터 tree와 blob의 내용 ID를 검증하고 같은 fd bytes와 대조한다."""
    _check_checkout_binding(code_root, root_fd, git_fd)
    _check_git_metadata(git_fd)
    revision = approved.lower()
    with tempfile.TemporaryDirectory(prefix="a6-git-home-") as home:
        environment = _git_environment(home)
        # 논리 ref 조회로 packed replace도 거부한다.
        if _git_query(code_root, environment, "for-each-ref", "--format=%(refname)", "refs/replace/"):
            raise ValueError
        if _git_query(code_root, environment, "rev-parse", "--verify", "HEAD") != revision.encode() + b"\n":
            raise ValueError
        commit = _authenticated_object(code_root, environment, revision, b"commit")
        first_line, newline, _ = commit.partition(b"\n")
        tree = re.fullmatch(rb"tree ([0-9a-f]{40})", first_line)
        if not newline or tree is None:
            raise ValueError
        top = _tree_entries(_authenticated_object(code_root, environment, tree[1].decode("ascii"), b"tree"))
        mode, scripts_oid = top.get(b"scripts", (None, None))
        if mode != b"40000":
            raise ValueError
        scripts = _tree_entries(_authenticated_object(code_root, environment, scripts_oid, b"tree"))

        # 필수 tuple은 scripts 바로 아래의 파일만 가리킨다. Git에 경로 해석을 위임하지 않는다.
        sources = {}
        for relative in _REQUIRED_FILES:
            filename = relative.removeprefix("scripts/").encode("ascii")
            mode, oid = scripts.get(filename, (None, None))
            if mode not in (b"100644", b"100755"):
                raise ValueError
            blob = _authenticated_object(code_root, environment, oid, b"blob")
            local = launcher_source if relative == _REQUIRED_FILES[0] else _source_bytes(root_fd, relative)
            if local != blob:
                raise ValueError
            sources[relative] = blob
    _check_checkout_binding(code_root, root_fd, git_fd)
    return sources


def _is_stdlib(name):
    """직접 및 동적 import와 cache에 같은 표준 라이브러리 이름 기준을 쓴다."""
    return name.partition(".")[0] in sys.stdlib_module_names


def _check_module_cache():
    """finder를 거치지 않는 cache hit을 막기 위해 기존 비stdlib 이름을 거부한다."""
    if any(name != "__main__" and not _is_stdlib(name) for name in sys.modules):
        raise ValueError


def _module_in_checkout(module, code_root):
    """파일과 namespace 출처를 검사해 허용 목록 밖 checkout 모듈을 찾는다."""
    if not isinstance(module, ModuleType):
        return False
    metadata = vars(module)
    spec = metadata.get("__spec__")
    paths = (metadata.get("__file__"), getattr(spec, "origin", None), *metadata.get("__path__", ()))
    prefix = code_root.rstrip("/") + "/"
    return any(isinstance(path, str) and os.path.isabs(path)
               and (path == code_root or os.path.normpath(path).startswith(prefix)) for path in paths)


class _ProjectImportGuard:
    """importlib의 미등록 이름 탐색도 디스크 finder에 도달하기 전에 막는다."""

    def find_spec(self, fullname, path=None, target=None):
        if not _is_stdlib(fullname):
            raise ImportError
        return None


@contextmanager
def _snapshot_modules(code_root, sources):
    """검색 경로가 빈 scripts 아래에서 승인 buffer를 의존 순서대로 실행한다."""
    _check_module_cache()
    main_module = sys.modules["__main__"]
    registered = {}
    package = ModuleType("scripts")
    package.__package__ = "scripts"
    package.__path__ = ()
    package.__spec__ = ModuleSpec("scripts", loader=None, is_package=True)
    package.__spec__.submodule_search_locations = package.__path__

    def is_bound(name):
        return (name in registered and sys.modules.get(name) is registered[name]
                and (name == "scripts" or vars(package).get(name.rpartition(".")[2]) is registered[name]))

    def check_closure():
        if sys.modules.get("__main__") is not main_module:
            raise ValueError
        if any(not is_bound(name) for name in registered):
            raise ValueError
        if package.__path__ != () or package.__spec__.submodule_search_locations != ():
            raise ValueError
        for name, module in tuple(sys.modules.items()):
            if name == "__main__" or name in registered:
                continue
            # 출처가 없거나 checkout 밖이어도 미등록 비stdlib cache는 허용하지 않는다.
            if not _is_stdlib(name) or _module_in_checkout(module, code_root):
                raise ValueError

    def verified_import(name, globals=None, locals=None, fromlist=(), level=0):
        if level:
            name = resolve_name("." * level + name, globals["__package__"])
        if name == "scripts" or name.startswith("scripts."):
            required = [name]
            if name == "scripts":
                required.extend(f"scripts.{child}" for child in fromlist or ())
            if any(not is_bound(item) for item in required):
                raise ImportError
            return registered[name if fromlist else "scripts"]
        if not _is_stdlib(name):
            raise ImportError
        return builtins.__import__(name, globals, locals, fromlist, 0)

    check_closure()
    safe_builtins = {**vars(builtins), "__import__": verified_import}
    guard = _ProjectImportGuard()
    registered["scripts"] = sys.modules["scripts"] = package
    sys.meta_path.insert(0, guard)
    try:
        for name, relative in zip(_PROJECT_MODULES, _REQUIRED_FILES[1:], strict=True):
            filename = os.path.join(code_root, relative)
            module = ModuleType(name)
            module.__package__ = "scripts"
            module.__file__ = filename
            module.__spec__ = ModuleSpec(name, loader=None, origin=filename)
            module.__dict__["__builtins__"] = safe_builtins
            registered[name] = sys.modules[name] = module
            setattr(package, name.rpartition(".")[2], module)
            exec(compile(sources[relative], filename, "exec", dont_inherit=True), module.__dict__)
        check_closure()
        yield registered[_PROJECT_MODULES[-1]]
        check_closure()
    finally:
        sys.meta_path.remove(guard)
        for name in reversed(registered):
            sys.modules.pop(name, None)


def _parse_arguments(argv):
    """정해진 플래그를 한 번씩만 받고 승인 commit의 원문 형식을 검증한다."""
    if len(argv) != 2 * len(_FLAGS):
        raise ValueError
    options = dict(zip(argv[::2], argv[1::2]))
    if options.keys() != set(_FLAGS) or any(
        not value or value.startswith("--") for value in options.values()
    ):
        raise ValueError
    if re.fullmatch(r"[0-9a-fA-F]{40}", options["--approved-code-commit"]) is None:
        raise ValueError
    return options


def _failure(phase, reason, kind="LauncherError"):
    """경로, argv, 예외 내용이 없는 고정 실패 결과를 반환한다."""
    return {"phase": phase, "reason": reason, "type": kind}


def _dispatch(adapter, code_root, options, launcher_source):
    """B bootstrap 계약에 동일 snapshot으로 만든 tool 기록을 전달한다."""
    tool = {
        "path": _REQUIRED_FILES[0],
        "sha256": sha256(launcher_source).hexdigest(),
        "git_commit": options["--approved-code-commit"],
    }
    return adapter.bootstrap_command(
        code_root, options["--basis-attestation"], options["--basis-attestation-sha256"], tool,
    )


def _result_payload(result):
    """B5 설치 성공 결과 외에는 알려진 상태만 고정 실패 JSON으로 돌려준다."""
    status = result.get("status")
    if status == "installed_unverified":
        return 0, result
    if status not in ("precheck_failed", "failed_before_install", "install_attempted_unknown"):
        status = "bootstrap_failed"
    return 1, _failure("adapter", status, "AdapterError")


def main():
    """기동 전제를 확인한 뒤 승인 buffer에서 얻은 adapter로 연결한다."""
    phase, reason = "arguments", "invalid_arguments"
    try:
        options = _parse_arguments(sys.argv[1:])
        if not sys.flags.isolated or not sys.flags.dont_write_bytecode:
            raise ValueError
        phase, reason = "modules", "module_cache_conflict"
        _check_module_cache()
        phase, reason = "checkout", "invalid_launcher_checkout"
        with _checkout(sys.argv[0], main_file=sys.modules["__main__"].__file__) as checkout:
            phase, reason = "authority", "code_verification_failed"
            sources = _verified_sources(*checkout, options["--approved-code-commit"])
        code_root = checkout[0]
        phase, reason = "modules", "module_verification_failed"
        with _snapshot_modules(code_root, sources) as adapter:
            phase, reason = "adapter", "command_failed"
            result = _dispatch(adapter, code_root, options, sources[_REQUIRED_FILES[0]])
            status, payload = _result_payload(result)
        output = json.dumps(payload)
    except (Exception, SystemExit, KeyboardInterrupt):
        status = 1
        output = json.dumps(_failure(phase, reason))
    print(output)
    return status


if __name__ == "__main__":
    raise SystemExit(main())

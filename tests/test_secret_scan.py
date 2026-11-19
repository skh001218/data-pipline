"""H2 회귀: pre-commit(staged) 검사가 파일이 많아도 실제로 실행되고, 실행 오류를 통과로 처리하지 않는다."""
import secrets
import shutil
import string
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.docker
SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "secret-scan.sh"
N_FILES = 3000


def fake_token() -> str:
    # 실제 토큰이 아닌 무작위 문자열(GitHub 토큰 형식만 흉내)
    return "ghp_" + "".join(secrets.choice(string.ascii_letters + string.digits) for _ in range(36))


@pytest.fixture
def repo(tmp_path):
    if shutil.which("docker") is None:
        pytest.skip("docker 없음")
    r = tmp_path / "repo"
    r.mkdir()
    for cmd in (["init", "-q"], ["config", "user.email", "t@example.invalid"], ["config", "user.name", "t"]):
        subprocess.run(["git", *cmd], cwd=r, check=True)
    (r / "README").write_text("x\n")
    subprocess.run(["git", "add", "-A"], cwd=r, check=True)
    subprocess.run(["git", "commit", "-qm", "init"], cwd=r, check=True)
    return r


def scan(repo, *args):
    return subprocess.run(["bash", str(SCRIPT), *args], cwd=repo, capture_output=True, text=True, timeout=300)


def stage_many(repo, n):
    d = repo / "many"
    d.mkdir()
    for i in range(n):
        (d / f"f{i:05d}.txt").write_text(f"clean {i}\n")
    subprocess.run(["git", "add", "-A"], cwd=repo, check=True)


def test_no_staged_changes_exits_zero_with_message(repo):
    r = scan(repo, "--staged")
    assert r.returncode == 0 and "staged 변경 없음" in r.stdout


def test_many_clean_staged_files_are_actually_scanned(repo):
    stage_many(repo, N_FILES)
    r = scan(repo, "--staged")
    out = r.stdout + r.stderr
    assert r.returncode == 0, out
    assert "no leaks found" in out  # gitleaks 가 실제로 실행됐다는 증거
    assert "staged 변경 없음" not in out


def test_many_staged_files_with_one_leak_fail(repo):
    stage_many(repo, N_FILES)
    (repo / "many" / "zz_config.py").write_text(f'token = "{fake_token()}"\n')
    subprocess.run(["git", "add", "-A"], cwd=repo, check=True)
    r = scan(repo, "--staged")
    assert r.returncode == 1, r.stdout + r.stderr
    assert "leaks found: 1" in r.stdout + r.stderr


def test_worktree_mode_detects_untracked_leak_and_skips_ignored(repo):
    (repo / ".gitignore").write_text(".env\n")
    (repo / ".env").write_text(f'TOKEN="{fake_token()}"\n')  # 무시 대상: 검사하지 않음
    r = scan(repo)
    assert r.returncode == 0, r.stdout + r.stderr
    (repo / "new.py").write_text(f'token = "{fake_token()}"\n')  # 추적 전 새 파일
    r = scan(repo)
    assert r.returncode == 1, r.stdout + r.stderr


def test_git_failure_is_not_treated_as_pass(tmp_path):
    r = subprocess.run(["bash", str(SCRIPT), "--staged"], cwd=tmp_path, capture_output=True, text=True)
    assert r.returncode != 0  # git 저장소가 아님 → 실패

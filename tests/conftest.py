import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def load_env() -> dict:
    env = {}
    p = ROOT / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k] = v
    return env


@pytest.fixture
def lake(tmp_path):
    root = tmp_path / "lake"
    (root / "raw").mkdir(parents=True)
    (root / "data").mkdir(parents=True)
    return root


@pytest.fixture(scope="session")
def dotenv():
    env = load_env()
    if not env or shutil.which("docker") is None:
        pytest.skip(".env 또는 docker 없음")
    return env


@pytest.fixture(scope="session")
def pg_conninfo(dotenv):
    r = subprocess.run(["docker", "compose", "ps", "--status", "running", "-q", "postgres"],
                       cwd=ROOT, capture_output=True, text=True)
    if not r.stdout.strip():
        pytest.skip("postgres 컨테이너가 실행 중이 아님 (docker compose up -d postgres)")
    return (f"host=127.0.0.1 port={dotenv.get('POSTGRES_PORT', '55432')} "
            f"dbname={dotenv['POSTGRES_DB']} user={dotenv['POSTGRES_USER']} "
            f"password={dotenv['POSTGRES_PASSWORD']} connect_timeout=5")


def compose_run(service: str, lake_root: Path, code: str) -> subprocess.CompletedProcess:
    env = {**os.environ, "LAKE_ROOT": str(lake_root)}
    return subprocess.run(
        ["docker", "compose", "--profile", "tools", "run", "--rm", "--no-deps", "-T",
         service, "python", "-c", code],
        cwd=ROOT, env=env, capture_output=True, text=True, timeout=180)

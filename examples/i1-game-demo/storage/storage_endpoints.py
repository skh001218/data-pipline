"""Publish local connection information for the running I1 storage project."""
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parent
CONTRACT = ROOT / "storage-contract.json"
SECRETS = ROOT / ".secrets"


def publish(status):
    contract = json.loads(CONTRACT.read_text())
    pgpass = []
    access = contract["database_access"]
    for role in ("operational", "mart"):
        database = access[role]
        address = subprocess.check_output(
            [ROOT / "storage-compose", "port", database["service"], "5432"], text=True
        ).strip()
        host, port = address.rsplit(":", 1)
        if host != access["host"]:
            raise RuntimeError(f"Unexpected listener address for {database['service']}")
        database["host_port"] = int(port)
        password = (ROOT / database["password_file"]).read_text().strip()
        pgpass.append(f"{host}:{port}:{database['database']}:{database['user']}:{password}\n")
    if access["operational"]["host_port"] == access["mart"]["host_port"]:
        raise RuntimeError("The two database ports must differ")

    if "game_reader" in access:
        reader = access["game_reader"]
        port = access["operational"]["host_port"]
        reader["host_port"] = port
        host = access["host"]
        user = reader["user"]
        database = reader["database"]
        password = (ROOT / reader["password_file"]).read_text().strip()
        reader_passfile = ROOT / reader["host_pgpass"]
        write_secret(reader_passfile, f"{host}:{port}:{database}:{user}:{password}\n")
        passfile = quote(str(reader_passfile), safe="")
        write_secret(ROOT / reader["host_dsn_file"],
                     f"postgresql://{user}@{host}:{port}/{database}?passfile={passfile}\n")

    write_secret(SECRETS / "pgpass", "".join(pgpass))
    contract["status"] = status
    write_contract(contract)


def write_secret(path, content):
    pending = path.with_name(path.name + ".new")
    with os.fdopen(os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as output:
        output.write(content)
    pending.replace(path)


def write_contract(contract):
    contract["updated_at"] = datetime.now(timezone.utc).isoformat()
    pending = CONTRACT.with_suffix(".new")
    pending.write_text(json.dumps(contract, indent=2) + "\n")
    pending.replace(CONTRACT)


if __name__ == "__main__":
    publish("database_healthy_verification_pending")

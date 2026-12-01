#!/usr/bin/env bash
set -euo pipefail
umask 077

scratch="$(cd "$(dirname "$0")/../.." && pwd)"
attempt=${1:?provide a new attempt directory name}
[[ $attempt =~ ^[a-zA-Z0-9_-]{1,16}$ ]]
export B4_RUN="$scratch/$attempt"
mkdir "$B4_RUN"
mkdir "$B4_RUN/socket" "$B4_RUN/pg" "$B4_RUN/tmp"
chmod 0755 "$B4_RUN/pg"
export TMPDIR="$B4_RUN/tmp"
export PYICEBERG_HOME="$B4_RUN"
export PYTHONDONTWRITEBYTECODE=1
repo="$(cd "$(dirname "$0")/.." && pwd)"
export PYTHONPATH="$repo/src:${B4_DEPS:?provide local Python dependencies}"
python_bin="${B4_PYTHON:?provide Python with PyArrow and psycopg}"
image=sha256:e754b839f447639b7004895f4d8a4bfcb4e9dbe3a1bc035f27f646562a16fd61
name="elp-v21-b4-qc8mb1b-$attempt"
args=(
  --name "$name" --pull never --network none --read-only --restart no --no-healthcheck
  --label io.elp.v21-b4=qc8mb1b --memory 256m --cpus 1 --pids-limit 80
  --shm-size 32m --log-driver none --tmpfs /tmp:rw,nosuid,nodev,noexec,size=8m
  --mount "type=bind,source=$B4_RUN/pg,target=/var/lib/postgresql"
  --mount "type=bind,source=$B4_RUN/socket,target=/var/run/postgresql"
  --env PGDATA=/var/lib/postgresql/b4data --env POSTGRES_DB=elp_b4
  --env 'POSTGRES_INITDB_ARGS=--auth-local=trust --auth-host=reject --locale=C.UTF-8'
  --env POSTGRES_PASSWORD=elp-b4-fixture-only --env POSTGRES_HOST_AUTH_METHOD=reject "$image"
  -c listen_addresses= -c unix_socket_directories=/var/run/postgresql -c wal_level=logical
  -c track_commit_timestamp=on -c max_replication_slots=1 -c max_slot_wal_keep_size=32MB -c shared_buffers=24MB
  -c timezone=UTC -c log_timezone=UTC
)
container=$(docker create "${args[@]}")
export B4_CONTAINER="$container"

cleanup() {
  local status=$?
  docker stop -t 5 "$container" >/dev/null 2>&1 || status=1
  docker rm "$container" >/dev/null || status=1
  local container_absent=true socket_absent=true
  if docker inspect "$container" >/dev/null 2>&1; then container_absent=false; status=1; fi
  if [[ -S $B4_RUN/socket/.s.PGSQL.5432 ]]; then socket_absent=false; status=1; fi
  {
    printf 'container=%s\n' "$container"
    printf 'container_absent=%s\n' "$container_absent"
    printf 'socket_absent=%s\n' "$socket_absent"
    printf 'exit=%s\n' "$status"
  } > "$B4_RUN/cleanup.txt"
  exit "$status"
}
trap cleanup EXIT
docker start -a "$container" >"$B4_RUN/postgres-startup.log" 2>&1 &
ready=false
for tick in {1..40}; do
  if docker exec "$container" sh -c 'test "$(head -1 "$PGDATA/postmaster.pid")" = 1 && pg_isready -q -h /var/run/postgresql -d elp_b4 -U postgres' >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 0.15
done
[[ $ready == true ]]
timeout -k 3s 40s "$python_bin" -B "$repo/tests/verify_b4_boundary.py" >"$B4_RUN/verify.log" 2>&1

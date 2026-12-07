#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

fixture_dir=$(mktemp -d "$PWD/.fixture.XXXXXXXX")
container=
stop_fixture() {
    if [[ -n "$container" ]]; then
        docker stop -t 5 "$container" >/dev/null
        docker container rm "$container" >/dev/null
        container=
    fi
}
cleanup() {
    stop_fixture
    python3 -c 'import shutil, sys; shutil.rmtree(sys.argv[1])' "$fixture_dir"
}
trap cleanup EXIT
mkdir "$fixture_dir/data" "$fixture_dir/socket"

start_fixture() {
    local wal_level=$1
    container=$(docker run --detach --pull never --network none \
        --user "$(id -u):$(id -g)" \
        --mount "type=bind,src=$fixture_dir/data,dst=/var/lib/postgresql" \
        --mount "type=bind,src=$fixture_dir/socket,dst=/var/run/postgresql" \
        -e POSTGRES_USER=elp_ops -e POSTGRES_DB=elp_ops \
        -e POSTGRES_HOST_AUTH_METHOD=trust postgres:18.7 \
        postgres -c "wal_level=$wal_level" -c "listen_addresses=" \
        -c "timezone=Asia/Seoul")
    for ((i = 0; i < 80; i++)); do
        if [[ $(docker exec "$container" cat /proc/1/comm 2>/dev/null) == postgres ]] &&
           psql_fixture elp_ops -c 'SELECT 1' >/dev/null 2>&1; then
            return
        fi
        sleep 0.25
    done
    docker logs "$container" >&2
    return 1
}

psql_fixture() {
    local database=$1
    shift
    docker exec -i "$container" psql -XqwAt -v ON_ERROR_STOP=1 \
        -h /var/run/postgresql -U elp_ops -d "$database" "$@"
}
reject() {
    local expected=$1
    shift
    if "$@" >"$fixture_dir/rejected.log" 2>&1; then
        echo "Unexpected success for $*" >&2
        return 1
    fi
    if ! rg -q -F -- "$expected" "$fixture_dir/rejected.log"; then
        cat "$fixture_dir/rejected.log" >&2
        return 1
    fi
}
check_empty() {
    [[ $(psql_fixture "$1" -c "SELECT to_regnamespace('game_synthetic') IS NULL") == t ]]
}
readback() {
    psql_fixture elp_ops -f - <readback.sql | python3 oracle.py
}

start_fixture replica
reject "requires wal_level=logical" psql_fixture elp_ops -f - <load-game.sql
check_empty elp_ops
echo "Non-logical WAL rejected without creating the schema"
stop_fixture

start_fixture logical
reject "requires the integrated operational database elp_ops" psql_fixture postgres -f - <load-game.sql
check_empty postgres
echo "Wrong database rejected without creating the schema"

sed '/^COMMIT;$/i SELECT 1 / 0;' load-game.sql |
    reject "division by zero" psql_fixture elp_ops -f -
check_empty elp_ops
echo "An injected error after seeding rolled back the schema and rows"

psql_fixture elp_ops -f - <load-game.sql
echo "Initial data and view"
readback

mapping_constraints=$(psql_fixture elp_ops -c "
    SELECT pg_get_constraintdef(oid)
    FROM pg_constraint
    WHERE connamespace = 'game_synthetic'::regnamespace
      AND contype IN ('p', 'f')
    ORDER BY 1")
[[ "$mapping_constraints" == $'FOREIGN KEY (player_id) REFERENCES game_synthetic.players(player_id)\nPRIMARY KEY (match_id)\nPRIMARY KEY (player_id)' ]]
[[ $(psql_fixture elp_ops -c "
    SELECT data_type
    FROM information_schema.columns
    WHERE table_schema = 'game_synthetic' AND table_name = 'matches'
      AND column_name = 'played_at'") == 'timestamp with time zone' ]]
echo "Source mapping keys, FK and event-time type verified in PostgreSQL"

reject 'schema "game_synthetic" already exists' psql_fixture elp_ops -f - <load-game.sql
echo "Repeated load rejected, with contents preserved"
readback

stop_fixture
start_fixture logical
echo "Data persisted after fixture container recreation"
readback

psql_fixture elp_ops -c "UPDATE game_synthetic.matches SET played_at = played_at + interval '1 microsecond' WHERE match_id = 1"
reject 'matches: first mismatch at ordered row 1 (key 1)' readback
echo "Oracle rejected timestamp drift with unchanged row counts and daily totals"

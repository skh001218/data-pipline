-- I1 operational database only. Run with psql -X -v ON_ERROR_STOP=1.
-- Canonical game-synthetic.sql SHA-256 f6e01efd98280154d7ba9e4e8afd33c57006802e302ff799a5e2addb9fc9c932
\set ON_ERROR_STOP on

BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL TIME ZONE 'UTC';

DO $guard$
BEGIN
    IF current_database() <> 'elp_ops' THEN
        RAISE EXCEPTION 'Game seed requires the integrated operational database elp_ops';
    END IF;
    IF current_setting('wal_level') <> 'logical' THEN
        RAISE EXCEPTION 'Game seed requires wal_level=logical';
    END IF;
END
$guard$;

-- Creating the namespace unconditionally refuses any existing contents.
CREATE SCHEMA game_synthetic;
CREATE TABLE game_synthetic.players (
    player_id integer PRIMARY KEY,
    synthetic_alias text NOT NULL UNIQUE,
    region text NOT NULL CHECK (region IN ('KR', 'JP', 'US'))
);
CREATE TABLE game_synthetic.matches (
    match_id integer PRIMARY KEY,
    played_at timestamptz NOT NULL,
    player_id integer NOT NULL REFERENCES game_synthetic.players,
    game_mode text NOT NULL CHECK (game_mode IN ('solo', 'team')),
    score integer NOT NULL CHECK (score >= 0)
);
INSERT INTO game_synthetic.players
SELECT id, 'synthetic-player-' || lpad(id::text, 3, '0'), (ARRAY['KR','JP','US'])[1 + (id - 1) % 3]
FROM generate_series(1, 12) AS id;
INSERT INTO game_synthetic.matches
SELECT id, TIMESTAMPTZ '2026-01-01T00:00:00Z' + ((id - 1) / 24) * INTERVAL '1 day' + ((id - 1) % 24) * INTERVAL '1 hour',
       1 + (id - 1) % 12, CASE WHEN id % 3 = 0 THEN 'team' ELSE 'solo' END, 100 + (id * 17) % 300
FROM generate_series(1, 72) AS id;
CREATE VIEW game_synthetic.daily_game_activity AS
SELECT (played_at AT TIME ZONE 'UTC')::date AS play_day, count(*) AS match_count,
       count(DISTINCT player_id) AS active_players, sum(score) AS total_score
FROM game_synthetic.matches
GROUP BY 1;

COMMIT;

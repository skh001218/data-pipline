CREATE SCHEMA silver_game_i1;
CREATE SCHEMA stage_game_i1;
CREATE SCHEMA gold_game_i1;

COMMENT ON SCHEMA silver_game_i1 IS 'I1 game-batch-gold seed snapshot v1';
COMMENT ON SCHEMA stage_game_i1 IS 'I1 game-batch-gold seed snapshot v1';
COMMENT ON SCHEMA gold_game_i1 IS 'I1 game-batch-gold seed snapshot v1';

CREATE TABLE silver_game_i1.players_current (
    player_id integer PRIMARY KEY,
    synthetic_alias text NOT NULL UNIQUE,
    region text NOT NULL CHECK (region IN ('KR', 'JP', 'US'))
);
CREATE TABLE silver_game_i1.matches (
    match_id integer PRIMARY KEY,
    played_at timestamptz NOT NULL,
    player_id integer NOT NULL REFERENCES silver_game_i1.players_current,
    game_mode text NOT NULL CHECK (game_mode IN ('solo', 'team')),
    score integer NOT NULL CHECK (score >= 0)
);

CREATE TABLE stage_game_i1.daily_game_activity (
    play_day date PRIMARY KEY,
    match_count bigint NOT NULL CHECK (match_count > 0),
    active_players bigint NOT NULL CHECK (active_players BETWEEN 1 AND match_count),
    total_score bigint NOT NULL CHECK (total_score >= 0)
);
CREATE TABLE gold_game_i1.daily_game_activity
    (LIKE stage_game_i1.daily_game_activity INCLUDING ALL);

CREATE TABLE stage_game_i1.publication (
    singleton boolean PRIMARY KEY CHECK (singleton),
    lineage jsonb NOT NULL,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

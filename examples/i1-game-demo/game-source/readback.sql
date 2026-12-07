\set ON_ERROR_STOP on

BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL search_path = pg_catalog;

SELECT json_build_object(
    'players', (
        SELECT coalesce(json_agg(
            json_build_array(player_id, synthetic_alias, region) ORDER BY player_id
        ), '[]'::json)
        FROM game_synthetic.players
    ),
    'matches', (
        SELECT coalesce(json_agg(
            json_build_array(match_id,
                to_char(played_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
                player_id, game_mode, score
            ) ORDER BY match_id
        ), '[]'::json)
        FROM game_synthetic.matches
    ),
    'daily_game_activity', (
        SELECT coalesce(json_agg(
            json_build_array(to_char(play_day, 'YYYY-MM-DD'), match_count, active_players, total_score)
            ORDER BY play_day
        ), '[]'::json)
        FROM game_synthetic.daily_game_activity
    )
);
COMMIT;

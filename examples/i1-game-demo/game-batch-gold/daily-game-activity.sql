INSERT INTO stage_game_i1.daily_game_activity (play_day, match_count, active_players, total_score)
SELECT (played_at AT TIME ZONE 'UTC')::date AS play_day, count(*) AS match_count,
       count(DISTINCT player_id) AS active_players, sum(score) AS total_score
FROM silver_game_i1.matches
GROUP BY 1;

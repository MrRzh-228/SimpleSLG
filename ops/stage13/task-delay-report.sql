WITH delays AS (
    SELECT TIMESTAMPDIFF(MICROSECOND, deadline, completed_at) / 1000.0 AS delay_ms
    FROM tasks
    WHERE task_id LIKE 'stage13-soak-due-%' AND status = 'succeeded' AND completed_at IS NOT NULL
      AND deadline >= @stage13_window_start AND completed_at <= @stage13_window_finish
), ranked AS (
    SELECT delay_ms, ROW_NUMBER() OVER (ORDER BY delay_ms) AS row_no,
        COUNT(*) OVER () AS sample_count
    FROM delays
)
SELECT JSON_OBJECT(
    'sample_count', COALESCE(MAX(sample_count), 0),
    'p50_ms', MAX(CASE WHEN row_no = CEIL(sample_count * 0.50) THEN delay_ms END),
    'p95_ms', MAX(CASE WHEN row_no = CEIL(sample_count * 0.95) THEN delay_ms END),
    'p99_ms', MAX(CASE WHEN row_no = CEIL(sample_count * 0.99) THEN delay_ms END),
    'maximum_ms', MAX(delay_ms),
    'expected_samples', @stage13_expected_due,
    'still_pending', (SELECT COUNT(*) FROM tasks
        WHERE task_id LIKE 'stage13-soak-due-%' AND status IN ('pending', 'running'))
) AS stage13_task_delay_json
FROM ranked;

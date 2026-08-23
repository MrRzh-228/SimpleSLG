-- Activate real due tasks and targeted deliveries after the bulk fixture is complete.
-- The future deadline is chosen by the wrapper so completion occurs inside the load window.
SET @stage13_due_tasks = COALESCE(@stage13_due_tasks, 16);
SET @stage13_due_delay_seconds = COALESCE(@stage13_due_delay_seconds, 600);

DELIMITER //
DROP PROCEDURE IF EXISTS stage13_activate_due//
CREATE PROCEDURE stage13_activate_due()
BEGIN
    DECLARE i INT UNSIGNED DEFAULT 0;
    DECLARE player_id BIGINT UNSIGNED;
    DECLARE building_id BIGINT UNSIGNED;
    DECLARE due_task_id VARCHAR(64);

    IF DATABASE() IS NULL OR DATABASE() IN ('slg', 'slg_dev', 'slg_test') THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT =
            'Stage 13 activation requires an explicitly selected non-default schema';
    END IF;
    IF @stage13_due_tasks < 1 OR @stage13_due_tasks > 32 OR
            @stage13_due_delay_seconds < 1 OR @stage13_due_delay_seconds > 1200 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Stage 13 activation values are outside safe bounds';
    END IF;
    IF (SELECT COUNT(*) FROM schema_migrations) <> 28 OR
            (SELECT MIN(version) FROM schema_migrations) <> 1 OR
            (SELECT MAX(version) FROM schema_migrations) <> 28 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Stage 13 activation requires migrations 1..28';
    END IF;

    START TRANSACTION;
    WHILE i < @stage13_due_tasks DO
        SET player_id = 1300001000000 + i;
        SET building_id = 1300003000000 + i;
        SET due_task_id = CONCAT('stage13-soak-due-', LPAD(i + 1, 6, '0'));

        UPDATE city_buildings SET level = 1, state = 'upgrading', task_id = due_task_id,
            started_at = UTC_TIMESTAMP(6),
            finish_at = TIMESTAMPADD(SECOND, @stage13_due_delay_seconds, UTC_TIMESTAMP(6)),
            completed_task_id = NULL, version = 1
        WHERE id = building_id;
        UPDATE tasks SET status = 'pending',
            deadline = TIMESTAMPADD(SECOND, @stage13_due_delay_seconds, UTC_TIMESTAMP(6)),
            attempts = 0, claim_owner = NULL, claim_until = NULL, result_payload = NULL,
            last_error = NULL, completed_at = NULL
        WHERE task_id = due_task_id;

        INSERT INTO outbox_events
            (event_id, aggregate_type, aggregate_id, recipient_player_id, event_type,
             correlation_id, payload, payload_version, occurred_at, next_attempt_at)
        VALUES (UUID(), 'stage13_soak', building_id, player_id, 'task.changed.v1',
            CONCAT('stage13-soak-delivery-', LPAD(i + 1, 6, '0')),
            JSON_OBJECT('task_id', due_task_id, 'task_type', 'city.building.complete.v1',
                'status', 'pending', 'aggregate_id', building_id),
            1, UTC_TIMESTAMP(6),
            TIMESTAMPADD(SECOND, @stage13_due_delay_seconds, UTC_TIMESTAMP(6)));
        SET i = i + 1;
    END WHILE;
    COMMIT;

    SELECT JSON_OBJECT('schema', DATABASE(), 'due_tasks', @stage13_due_tasks,
        'due_delay_seconds', @stage13_due_delay_seconds,
        'targeted_events', @stage13_due_tasks) AS stage13_activation_json;
END//
CALL stage13_activate_due()//
DROP PROCEDURE stage13_activate_due//
DELIMITER ;

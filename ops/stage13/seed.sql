-- Stage 13 capacity fixture. Run only against an isolated, fully migrated candidate schema.
-- Optional session variables: @stage13_players, @stage13_backlog_tasks, @stage13_due_tasks.
SET @stage13_players = COALESCE(@stage13_players, 1000);
SET @stage13_backlog_tasks = COALESCE(@stage13_backlog_tasks, 100000);
SET @stage13_due_tasks = COALESCE(@stage13_due_tasks, 16);
SET @stage13_allow_small_fixture = COALESCE(@stage13_allow_small_fixture, 0);

DELIMITER //
DROP PROCEDURE IF EXISTS stage13_seed_capacity//
CREATE PROCEDURE stage13_seed_capacity()
BEGIN
    DECLARE i INT UNSIGNED DEFAULT 0;
    DECLARE account_id BIGINT UNSIGNED;
    DECLARE player_id BIGINT UNSIGNED;
    DECLARE city_id BIGINT UNSIGNED;
    DECLARE building_id BIGINT UNSIGNED;
    DECLARE due_task_id VARCHAR(64);

    IF DATABASE() IS NULL OR DATABASE() IN ('slg', 'slg_dev', 'slg_test') THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT =
            'Stage 13 seed requires an explicitly selected non-default schema';
    END IF;
    IF @stage13_players < 1 OR @stage13_players > 4096 OR
            @stage13_backlog_tasks < 1 OR @stage13_backlog_tasks > 1000000 OR
            @stage13_due_tasks < 1 OR @stage13_due_tasks > 32 OR
            @stage13_due_tasks > @stage13_players THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Stage 13 seed counts are outside safe bounds';
    END IF;
    IF @stage13_backlog_tasks < 100000 AND @stage13_allow_small_fixture <> 1 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT =
            'A fixture below 100000 backlog tasks requires explicit short-smoke authorization';
    END IF;
    IF (SELECT COUNT(*) FROM schema_migrations) <> 28 OR
            (SELECT MIN(version) FROM schema_migrations) <> 1 OR
            (SELECT MAX(version) FROM schema_migrations) <> 28 OR
            (SELECT COUNT(DISTINCT version) FROM schema_migrations) <> 28 THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Stage 13 seed requires exact migrations 1..28';
    END IF;

    INSERT INTO worlds (id, world_name, width, height, status, version)
    VALUES (130013, 'stage13-soak-world', 64, 64, 1, 1)
    ON DUPLICATE KEY UPDATE world_name = VALUES(world_name), width = VALUES(width),
        height = VALUES(height), status = 1;

    START TRANSACTION;
    SET i = 0;
    WHILE i < @stage13_players DO
        SET account_id = 1300000000000 + i;
        SET player_id = 1300001000000 + i;
        SET city_id = 1300002000000 + i;
        SET building_id = 1300003000000 + i;
        SET due_task_id = CONCAT('stage13-soak-due-', LPAD(i + 1, 6, '0'));

        INSERT INTO accounts (id, account_name, password_hash, status, version)
        VALUES (account_id, CONCAT('s13soak', LPAD(i + 1, 6, '0')),
            '$2b$12$stage13soakpasswordhashisnotused000000000000000000000', 1, 1)
        ON DUPLICATE KEY UPDATE status = 1;
        INSERT INTO players (id, account_id, world_id, player_name, player_name_normalized,
            status, version)
        VALUES (player_id, account_id, 130013, CONCAT('S13 Soak ', LPAD(i + 1, 6, '0')),
            CONCAT('s13-soak-', LPAD(i + 1, 6, '0')), 1, 1)
        ON DUPLICATE KEY UPDATE status = 1;
        INSERT INTO cities (id, player_id, world_id, city_name, x, y, version)
        VALUES (city_id, player_id, 130013, CONCAT('S13 City ', LPAD(i + 1, 6, '0')),
            MOD(i, 64), FLOOR(i / 64), 1)
        ON DUPLICATE KEY UPDATE city_name = VALUES(city_name);
        INSERT INTO player_resources
            (player_id, resource_type, amount, capacity, rate_per_second, last_settled_at, version)
        VALUES
            (player_id, 'wood', 1000, 10000, 1, UTC_TIMESTAMP(6), 1),
            (player_id, 'stone', 1000, 10000, 1, UTC_TIMESTAMP(6), 1),
            (player_id, 'iron', 1000, 10000, 1, UTC_TIMESTAMP(6), 1),
            (player_id, 'food', 1000, 10000, 1, UTC_TIMESTAMP(6), 1)
        ON DUPLICATE KEY UPDATE amount = VALUES(amount), capacity = VALUES(capacity),
            rate_per_second = VALUES(rate_per_second), last_settled_at = VALUES(last_settled_at),
            version = 1;

        IF i < @stage13_due_tasks THEN
            INSERT INTO city_buildings (id, city_id, slot_no, building_type, level, state,
                task_id, started_at, finish_at, completed_task_id, version)
            VALUES (building_id, city_id, 1, 'farm', 1, 'upgrading', due_task_id,
                UTC_TIMESTAMP(6), DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 1 DAY), NULL, 1)
            ON DUPLICATE KEY UPDATE level = 1, state = 'upgrading', task_id = VALUES(task_id),
                started_at = VALUES(started_at), finish_at = VALUES(finish_at),
                completed_task_id = NULL, version = 1;
            INSERT INTO tasks (task_id, task_type, aggregate_type, aggregate_id, command_id,
                status, deadline, payload, payload_version, attempts, max_attempts,
                claim_owner, claim_until, result_payload, last_error, completed_at)
            VALUES (due_task_id, 'city.building.complete.v1', 'city_building', building_id,
                CONCAT('stage13-soak-due-command-', LPAD(i + 1, 6, '0')), 'pending',
                DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 1 DAY),
                JSON_OBJECT('player_id', player_id, 'building_id', building_id,
                    'target_level', 2), 1, 0, 10, NULL, NULL, NULL, NULL, NULL)
            ON DUPLICATE KEY UPDATE status = 'pending', deadline = VALUES(deadline),
                payload = VALUES(payload), attempts = 0, claim_owner = NULL, claim_until = NULL,
                result_payload = NULL, last_error = NULL, completed_at = NULL;
        ELSE
            INSERT INTO city_buildings (id, city_id, slot_no, building_type, level, state,
                task_id, started_at, finish_at, completed_task_id, version)
            VALUES (building_id, city_id, 1, 'farm', 1, 'idle', NULL, NULL, NULL, NULL, 1)
            ON DUPLICATE KEY UPDATE building_type = 'farm';
        END IF;
        SET i = i + 1;
    END WHILE;
    COMMIT;

    SET i = 0;
    START TRANSACTION;
    WHILE i < @stage13_backlog_tasks DO
        INSERT INTO tasks (task_id, task_type, aggregate_type, aggregate_id, command_id,
            status, deadline, payload, payload_version, attempts, max_attempts,
            claim_owner, claim_until, result_payload, last_error, completed_at)
        VALUES (CONCAT('stage13-soak-backlog-', LPAD(i + 1, 7, '0')),
            'stage13.capacity.pending.v1', 'stage13_soak', i + 1, NULL, 'pending',
            DATE_ADD(UTC_TIMESTAMP(6), INTERVAL 1 DAY), JSON_OBJECT('sequence', i + 1),
            1, 0, 10, NULL, NULL, NULL, NULL, NULL)
        ON DUPLICATE KEY UPDATE status = 'pending', deadline = VALUES(deadline), attempts = 0,
            claim_owner = NULL, claim_until = NULL, result_payload = NULL,
            last_error = NULL, completed_at = NULL;
        SET i = i + 1;
        IF MOD(i, 1000) = 0 THEN
            COMMIT;
            START TRANSACTION;
        END IF;
    END WHILE;
    COMMIT;

    SELECT JSON_OBJECT(
        'schema', DATABASE(),
        'accounts', (SELECT COUNT(*) FROM accounts WHERE id >= 1300000000000
            AND id < 1300000000000 + @stage13_players),
        'players', (SELECT COUNT(*) FROM players WHERE id >= 1300001000000
            AND id < 1300001000000 + @stage13_players),
        'resources', (SELECT COUNT(*) FROM player_resources WHERE player_id >= 1300001000000
            AND player_id < 1300001000000 + @stage13_players),
        'backlog_tasks', (SELECT COUNT(*) FROM tasks WHERE task_id LIKE 'stage13-soak-backlog-%'
            AND status IN ('pending', 'running')),
        'due_building_tasks', (SELECT COUNT(*) FROM tasks WHERE task_id LIKE 'stage13-soak-due-%'
            AND status = 'pending')) AS stage13_seed_json;
END//
CALL stage13_seed_capacity()//
DROP PROCEDURE stage13_seed_capacity//
DELIMITER ;

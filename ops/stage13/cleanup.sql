-- Deletes only the deterministic Stage 13 soak namespace. It never drops a schema or database.
DELIMITER //
DROP PROCEDURE IF EXISTS stage13_cleanup_capacity//
CREATE PROCEDURE stage13_cleanup_capacity()
BEGIN
    IF DATABASE() IS NULL OR DATABASE() IN ('slg', 'slg_dev', 'slg_test') THEN
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT =
            'Stage 13 cleanup requires an explicitly selected non-default schema';
    END IF;

    START TRANSACTION;
    DELETE FROM websocket_deliveries
        WHERE player_id >= 1300001000000 AND player_id < 1300001004096;
    DELETE FROM outbox_events
        WHERE (recipient_player_id >= 1300001000000 AND recipient_player_id < 1300001004096)
           OR (aggregate_type = 'city_building' AND aggregate_id >= 1300003000000
               AND aggregate_id < 1300003004096);
    DELETE FROM tasks WHERE task_id LIKE 'stage13-soak-backlog-%'
        OR task_id LIKE 'stage13-soak-due-%';
    DELETE FROM player_leases
        WHERE player_id >= 1300001000000 AND player_id < 1300001004096;
    DELETE FROM city_buildings
        WHERE id >= 1300003000000 AND id < 1300003004096;
    DELETE FROM player_resources
        WHERE player_id >= 1300001000000 AND player_id < 1300001004096;
    DELETE FROM cities WHERE id >= 1300002000000 AND id < 1300002004096;
    DELETE FROM players WHERE id >= 1300001000000 AND id < 1300001004096;
    DELETE FROM accounts WHERE id >= 1300000000000 AND id < 1300000004096;
    DELETE FROM partition_leases WHERE world_id = 130013;
    DELETE FROM tiles WHERE world_id = 130013;
    DELETE FROM worlds WHERE id = 130013;
    COMMIT;

    SELECT JSON_OBJECT('schema', DATABASE(), 'cleanup', 'complete') AS stage13_cleanup_json;
END//
CALL stage13_cleanup_capacity()//
DROP PROCEDURE stage13_cleanup_capacity//
DELIMITER ;

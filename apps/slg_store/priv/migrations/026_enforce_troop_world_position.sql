-- 025 是 readiness 不成立的显式过渡版本；本条原子 ALTER 同时收紧五列并建立最终两个 FK，
-- 只有 026 effect contract 完整成立后业务节点才能恢复 ready。
ALTER TABLE troops
    MODIFY COLUMN world_id BIGINT UNSIGNED NOT NULL,
    MODIFY COLUMN x INT UNSIGNED NOT NULL,
    MODIFY COLUMN y INT UNSIGNED NOT NULL,
    MODIFY COLUMN partition_x INT UNSIGNED NOT NULL,
    MODIFY COLUMN partition_y INT UNSIGNED NOT NULL,
    ADD CONSTRAINT fk_troops_world FOREIGN KEY (world_id) REFERENCES worlds(id)
        ON DELETE RESTRICT ON UPDATE RESTRICT,
    ADD CONSTRAINT fk_troops_active_march FOREIGN KEY (active_march_id) REFERENCES marches(id)
        ON DELETE RESTRICT ON UPDATE RESTRICT

-- 先以可空列扩展旧 troop，DDL 原子提交；下一版本再幂等回填旧角色的主城位置。
ALTER TABLE troops
    ADD COLUMN world_id BIGINT UNSIGNED NULL AFTER city_id,
    ADD COLUMN x INT UNSIGNED NULL AFTER world_id,
    ADD COLUMN y INT UNSIGNED NULL AFTER x,
    ADD COLUMN partition_x INT UNSIGNED NULL AFTER y,
    ADD COLUMN partition_y INT UNSIGNED NULL AFTER partition_x,
    ADD COLUMN active_march_id BIGINT UNSIGNED NULL AFTER partition_y,
    ADD KEY idx_troops_partition (world_id, partition_x, partition_y, id),
    ADD UNIQUE KEY uk_troops_active_march (active_march_id),
    ADD CONSTRAINT fk_troops_world FOREIGN KEY (world_id) REFERENCES worlds(id)
        ON DELETE RESTRICT ON UPDATE RESTRICT,
    ADD CONSTRAINT chk_troops_state CHECK (state IN ('idle', 'marching'))

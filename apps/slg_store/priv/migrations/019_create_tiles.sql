-- tiles 是地图地形与后续占用状态的 MySQL 权威记录；Partition 进程只缓存这些行的可重建投影。
CREATE TABLE IF NOT EXISTS tiles (
    world_id BIGINT UNSIGNED NOT NULL,
    x INT UNSIGNED NOT NULL,
    y INT UNSIGNED NOT NULL,
    partition_x INT UNSIGNED NOT NULL,
    partition_y INT UNSIGNED NOT NULL,
    terrain_type VARCHAR(16) NOT NULL,
    passable BOOLEAN NOT NULL,
    move_cost INT UNSIGNED NOT NULL,
    version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (world_id, x, y),
    KEY idx_tiles_partition (world_id, partition_x, partition_y, y, x),
    CONSTRAINT fk_tiles_world FOREIGN KEY (world_id) REFERENCES worlds(id)
        ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT chk_tiles_terrain CHECK (terrain_type IN ('plain', 'forest', 'mountain', 'water')),
    CONSTRAINT chk_tiles_movement CHECK (
        (passable = TRUE AND move_cost > 0) OR (passable = FALSE AND move_cost = 0)
    ),
    -- version 是地块乐观并发/事件快照的正整数版本，0 永远不是已发布状态。
    CONSTRAINT chk_tiles_version CHECK (version > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci

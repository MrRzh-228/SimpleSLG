-- MySQL 是逻辑 Partition owner/epoch 的唯一权威；稳定三元主键不随节点扩缩容改变。
CREATE TABLE IF NOT EXISTS partition_leases (
    world_id BIGINT UNSIGNED NOT NULL,
    partition_x INT UNSIGNED NOT NULL,
    partition_y INT UNSIGNED NOT NULL,
    owner_instance_id VARBINARY(128) NOT NULL,
    epoch BIGINT UNSIGNED NOT NULL,
    lease_until DATETIME(6) NOT NULL,
    version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (world_id, partition_x, partition_y),
    KEY idx_partition_leases_expiry (lease_until, world_id, partition_x, partition_y),
    KEY idx_partition_leases_owner (owner_instance_id, lease_until),
    CONSTRAINT fk_partition_leases_world FOREIGN KEY (world_id) REFERENCES worlds(id)
        ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT chk_partition_leases_epoch CHECK (epoch > 0),
    CONSTRAINT chk_partition_leases_owner CHECK (OCTET_LENGTH(owner_instance_id) BETWEEN 1 AND 128),
    CONSTRAINT chk_partition_leases_version CHECK (version > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci

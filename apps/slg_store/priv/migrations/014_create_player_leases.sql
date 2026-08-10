-- MySQL 保存玩家进程的权威租约与 fencing epoch；global 注册表仅用于可重建的位置发现。
CREATE TABLE IF NOT EXISTS player_leases (
    player_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    owner_instance_id VARCHAR(255) NOT NULL,
    epoch BIGINT UNSIGNED NOT NULL,
    lease_until DATETIME(6) NOT NULL,
    version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    KEY idx_player_lease_expiry (lease_until),
    CONSTRAINT fk_player_lease_player FOREIGN KEY (player_id) REFERENCES players(id)
        ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci

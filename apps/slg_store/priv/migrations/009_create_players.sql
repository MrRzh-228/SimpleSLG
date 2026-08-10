CREATE TABLE IF NOT EXISTS players (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    account_id BIGINT UNSIGNED NOT NULL,
    world_id BIGINT UNSIGNED NOT NULL,
    player_name VARCHAR(32) NOT NULL,
    player_name_normalized VARCHAR(32) NOT NULL,
    status TINYINT UNSIGNED NOT NULL DEFAULT 1,
    version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    UNIQUE KEY uk_players_account_world (account_id, world_id),
    UNIQUE KEY uk_players_world_name (world_id, player_name_normalized),
    KEY idx_players_account (account_id),
    CONSTRAINT fk_players_account FOREIGN KEY (account_id) REFERENCES accounts(id),
    CONSTRAINT fk_players_world FOREIGN KEY (world_id) REFERENCES worlds(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci

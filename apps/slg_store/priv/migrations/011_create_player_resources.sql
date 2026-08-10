CREATE TABLE IF NOT EXISTS player_resources (
    player_id BIGINT UNSIGNED NOT NULL,
    resource_type VARCHAR(16) NOT NULL,
    amount BIGINT UNSIGNED NOT NULL,
    capacity BIGINT UNSIGNED NOT NULL,
    rate_per_second BIGINT UNSIGNED NOT NULL,
    last_settled_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    PRIMARY KEY (player_id, resource_type),
    CONSTRAINT fk_resources_player FOREIGN KEY (player_id) REFERENCES players(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci

CREATE TABLE IF NOT EXISTS processed_commands (
    command_id VARCHAR(64) NOT NULL PRIMARY KEY,
    command_type VARCHAR(128) NOT NULL,
    owner_id BIGINT UNSIGNED NULL,
    result_payload JSON NULL,
    processed_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    expires_at DATETIME(6) NULL,
    KEY idx_processed_commands_expiry (expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci

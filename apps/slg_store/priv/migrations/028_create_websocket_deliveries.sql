-- MySQL 保存断线后仍可恢复的推送事实；connection PID、mailbox credit 与 pg 成员不进入本表。
CREATE TABLE websocket_deliveries (
    delivery_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(36) NOT NULL,
    player_id BIGINT UNSIGNED NOT NULL,
    event_type VARCHAR(128) NOT NULL,
    correlation_id VARCHAR(64) NOT NULL,
    payload JSON NOT NULL,
    payload_version INT UNSIGNED NOT NULL,
    occurred_at DATETIME(6) NOT NULL,
    attempts INT UNSIGNED NOT NULL DEFAULT 0,
    next_attempt_at DATETIME(6) NOT NULL,
    claim_owner VARCHAR(255) NULL,
    claim_until DATETIME(6) NULL,
    acked_at DATETIME(6) NULL,
    failed_at DATETIME(6) NULL,
    last_error VARCHAR(512) NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
        ON UPDATE CURRENT_TIMESTAMP(6),
    UNIQUE KEY uk_websocket_deliveries_event_player (event_id, player_id),
    KEY idx_websocket_deliveries_claim
        (acked_at, failed_at, next_attempt_at, claim_until, delivery_id),
    KEY idx_websocket_deliveries_player (player_id, acked_at, delivery_id),
    CONSTRAINT fk_websocket_deliveries_player
        FOREIGN KEY (player_id) REFERENCES players(id)
        ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT chk_websocket_deliveries_payload_version CHECK (payload_version > 0),
    CONSTRAINT chk_websocket_deliveries_claim_pair
        CHECK ((claim_owner IS NULL) = (claim_until IS NULL)),
    CONSTRAINT chk_websocket_deliveries_terminal
        CHECK (acked_at IS NULL OR failed_at IS NULL)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci

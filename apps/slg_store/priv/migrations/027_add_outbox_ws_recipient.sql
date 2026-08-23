-- 可推送事件必须在领域事务中显式指定接收玩家；NULL 保留既有非 WebSocket outbox 语义。
-- relay 不得从 aggregate_id 猜测 player_id，因为该字段也可能保存 building/task/march ID。
ALTER TABLE outbox_events
    ADD COLUMN recipient_player_id BIGINT UNSIGNED NULL AFTER aggregate_id,
    ADD KEY idx_outbox_ws_recipient (recipient_player_id, published_at, id),
    ADD CONSTRAINT fk_outbox_ws_recipient_player
        FOREIGN KEY (recipient_player_id) REFERENCES players(id)
        ON DELETE RESTRICT ON UPDATE RESTRICT

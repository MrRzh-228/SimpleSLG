-- 发布器需要持久 claim fencing；发布进程重启后，过期 claim 可被另一节点重新领取。
ALTER TABLE outbox_events
    ADD COLUMN max_attempts INT UNSIGNED NOT NULL DEFAULT 10 AFTER attempts,
    ADD COLUMN claim_owner VARCHAR(255) NULL AFTER max_attempts,
    ADD COLUMN claim_until DATETIME(6) NULL AFTER claim_owner,
    ADD COLUMN failed_at DATETIME(6) NULL AFTER claim_until,
    ADD KEY idx_outbox_claim (published_at, failed_at, next_attempt_at, claim_until, id),
    ADD CONSTRAINT chk_outbox_attempts CHECK (attempts <= max_attempts),
    ADD CONSTRAINT chk_outbox_max_attempts CHECK (max_attempts BETWEEN 1 AND 10)

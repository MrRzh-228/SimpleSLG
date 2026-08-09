ALTER TABLE outbox_events ADD COLUMN correlation_id VARCHAR(64) NOT NULL DEFAULT 'legacy' AFTER event_type, ADD KEY idx_outbox_correlation (correlation_id)

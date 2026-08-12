-- 升级 task_id 是完成重放的稳定幂等键；即使 scheduler 在领域提交后宕机，也能识别已完成 task。
ALTER TABLE city_buildings
    ADD COLUMN task_id VARCHAR(64) NULL AFTER state,
    ADD COLUMN started_at DATETIME(6) NULL AFTER task_id,
    ADD COLUMN finish_at DATETIME(6) NULL AFTER started_at,
    ADD COLUMN completed_task_id VARCHAR(64) NULL AFTER finish_at,
    ADD UNIQUE KEY uk_city_buildings_task (task_id),
    ADD UNIQUE KEY uk_city_buildings_completed_task (completed_task_id),
    ADD KEY idx_city_buildings_finish (state, finish_at, id),
    ADD CONSTRAINT chk_city_buildings_state CHECK (state IN ('idle', 'upgrading'))

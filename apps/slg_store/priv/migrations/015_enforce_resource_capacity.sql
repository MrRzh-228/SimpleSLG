-- 资源结算、消费和容量调整都必须保持 amount 不超过 capacity；由数据库兜底拒绝越界写入。
ALTER TABLE player_resources
    ADD CONSTRAINT chk_player_resources_capacity CHECK (amount <= capacity)

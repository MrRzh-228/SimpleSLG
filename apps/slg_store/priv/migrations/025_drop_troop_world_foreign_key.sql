-- 为最终非空位置约束解除旧 world FK；本版本不改变列可空性或其他 troop 不变量。
-- MySQL 在同一 ALTER 内仍会对刚 DROP 的同名 FK 做重名检查，因此先把解绑作为独立、
-- 可验证且可恢复的版本边界；026 再收紧位置列并恢复最终 FK。
ALTER TABLE troops
    DROP FOREIGN KEY fk_troops_world

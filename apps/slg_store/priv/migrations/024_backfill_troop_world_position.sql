-- 旧 troop 的唯一已知位置是主城；条件更新使 DML 提交后账本中断仍可安全重放。
UPDATE troops t
JOIN cities c ON c.id = t.city_id
SET t.world_id = c.world_id,
    t.x = c.x,
    t.y = c.y,
    t.partition_x = FLOOR(c.x / 32),
    t.partition_y = FLOOR(c.y / 32)
WHERE t.world_id IS NULL

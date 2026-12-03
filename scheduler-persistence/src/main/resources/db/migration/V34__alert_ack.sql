-- V34: 告警认领(ack) —— 人工协作层,不是状态权威。
--
-- 设计边界(关键):alert_episode.status 的 PENDING→OPEN→RESOLVED 只能由 AlertEngine 按信号推进,
-- 人工不得直写。理由:引擎是声明式状态机,手动置 RESOLVED 会在下一拍被 findActiveByKey 判为"无活跃行"
-- 从而重新 INSERT 一条新 PENDING —— 告警当场"复活",且历史里留下两条互不相干的 episode。
--
-- 因此人工干预只落在"谁在处理"这一维:
--   acked_by  认领人名字(冗余存名:操作者可能被停用/改名,历史卡片仍要显示当初是谁接的)
--   acked_at  认领时刻(UI 用它算「已认领 12m」,超久没人动就靠运维自己判断要不要接手)
-- 引擎的 UPDATE 语句不触碰这两列,故认领标记会一路跟随该 episode,直到它 RESOLVED(随历史归档)
-- 或 PENDING 未确认回落被 DELETE(从未确认的告警消失,认领随之作废,符合直觉)。
ALTER TABLE alert_episode ADD COLUMN acked_by text;
ALTER TABLE alert_episode ADD COLUMN acked_at timestamptz;

-- 不加索引:alert_episode 只保留活跃行 + 近 7 天历史(AlertEngine.pruneResolved),量级在百行内,
-- 全表扫描比维护索引更划算。

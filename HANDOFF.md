# 交接文档：Polymarket 天气最高温纸面监控

最后更新：2026-07-19（Asia/Shanghai）。项目是本地 Python asyncio 服务和静态仪表盘；任何路径均为**纸面交易**，没有钱包、密钥、签名或真实下单接口。

## 当前运行与入口

- 监控：`python -m weatherbot --config config.yaml run`
- 仪表盘：`python -m weatherbot.dashboard --config config.yaml --port 5174`
- 页面：<http://127.0.0.1:5174>
- 测试：`$env:PYTHONPATH='src'; python -m pytest -q -p no:cacheprovider`
- 静态检查：`python -m ruff check src tests`

`config.yaml` 是本地运行配置（被 git 忽略）。当前市场日为：上海、北京、东京 2026-07-20；伦敦 2026-07-19。`market_date` 是固定事件日，不会随本地午夜滚动；切换交易日需改配置并重启监控。

## 当前策略

1. Gamma 发现城市指定当地日期的活动天气事件，解析温度桶及其 `No` token。
2. 严格使用市场规则指定的结算来源、站点、日期、时区与精度。来源/规则/日期/站点不匹配、过期或解析失败均 fail-closed。
3. 从有效官方快照保留“当日最高温下界”（已观测日高或当前站温的历史最高值），将包含该温度的市场桶设为锁定桶。无精确桶时可锁定 `≤` 桶，例如 19°C 锁定 “19°C or below”。
4. 价格触发只用于官方气象复核：锁定桶 `<90¢` 时价格双向每波动 4¢ 复核；`>90¢` 至 `<99¢` 每创新高整 1¢，`≥99¢` 每创新高 0.1¢，`≥99.9¢` 时每两分钟复核。锁定桶连续五分钟未复核时强制复核一次。锁定桶紧邻较低温度桶每双向波动 5¢ 复核；之上相邻第一、第二个温度桶分别每双向波动 5¢、6¢ 复核；它们不直接买入。
5. 官方复核有效后：
   - 锁定桶 NO 只触发官方气象复核，绝不买入；
   - 低于官方运行最高温的桶 NO 被确认排除后自动买入，`entry_mode=officially_excluded`，不需要各自先到 90¢。
6. 单笔最多 100 shares / 100 USDC；同城市同日累计买入最多 500 USDC。模拟前会刷新只读 CLOB 盘口、费用、最小下单量和市场状态。
7. 开仓后，最新 NO 买一价达到 `≥99.9¢` 时，立即发起卖出尝试并刷新 CLOB L2 买盘；实际只向 `≥99.9¢` 买盘模拟 FAK 卖出。支持部分退出，剩余份额继续监控。

## 盈利、止盈与数据恢复

- 入场按逐档 ask 计算买入成本和 CLOB taker fee；99.9¢ 出场收入也扣实时 fee。无严格正收益空间时写入 `paper_skip`，不会买入。
- 止盈不是保证成交：必须存在 REST 刷新的 ≥99.9¢ L2 买盘。盘口缺失、市场暂停或刷新失败都不伪造卖出。
- `paper_exit` 记录成本分摊、双边费用、已实现盈亏、退出档位和剩余份额。
- `data/records.jsonl` 中的 `paper_fill` 与 `paper_exit` 会在重启后重建未平仓纸面仓位；卖出不会重置当天买入上限。

## 来源与安全边界

- Wunderground 是部分市场指定结算源，但不是政府官方 API。必须遵循其访问条款；获取失败时仅告警，不使用替代站点或天气 App。
- 前端只通过 `/api/state` 读取审计，并连接公开 CLOB market WebSocket 显示低延迟盘口；没有认证或真实交易能力。
- 审计：`data/records.jsonl`；原始 WebSocket 帧：`data/frames.jsonl`；天气原始快照：`data/snapshots/`。

## 关键代码与验证

- 策略、仓位与止盈编排：`src/weatherbot/service.py`
- 盘口高水位、费用、纸面买卖撮合：`src/weatherbot/market.py`
- 类型：`src/weatherbot/models.py`
- 市场发现/天气适配：`src/weatherbot/discovery.py`、`src/weatherbot/weather.py`
- 仪表盘：`src/weatherbot/dashboard.py` 与 `frontend/`
- 测试：`tests/test_service.py`、`tests/test_market.py`

交接时验证结果：`35 passed`，且 `ruff check src tests` 通过。修改城市或 `market_date` 后，必须重启监控；仪表盘会自动重读配置。

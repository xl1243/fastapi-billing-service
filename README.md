# billing_service

FastAPI 架构下的**充值扣费体系 + 余额阈值提醒**参考实现。

对应调研报告 `../充值扣费与余额提醒-调研.md` 的**方案 A（自建轻量账本）**。
结论依据：FastAPI 生态没有「装上就能用」的成熟钱包系统；FlexPrice 成熟但为 Go + AGPL；
PayWall 项目较新、生产案例少。所以自建，但四个核心设计全部照成熟系统的共同做法来。

## 四个核心设计

| 设计 | 实现位置 | 为什么 |
|---|---|---|
| **双式记账** | `app/services/ledger.py` `_post_entries` | 每笔交易至少两条分录，`CREDIT 合计 == DEBIT 合计`，不平直接回滚。`wallets` 表的 `available`/`frozen` 只是物化快读，真实余额可由分录重算 |
| **预扣 → 结算 → 释放** | `hold` / `settle` / `void` | 余额校验和真实扣费之间必须冻结，否则并发会刷穿；业务失败走 `void` 原路退回 |
| **幂等键** | `transactions.request_id` 唯一索引 | 开头查一次挡「已提交」的重复，`_begin_or_replay` 撞唯一索引挡「正在路上」的并发 |
| **整数金额** | 全链路 `int`，单位「分」 | 禁止 float 累加 |

余额提醒用的是 **armed/sent 状态机**，不是 `if balance < threshold: 弹窗`：
只在状态迁移时提醒一次 → 持续低位不再弹 → 回到阈值之上才重新武装。去重标记落库
（`alert_states`），不靠内存，重启和多副本都不丢。

## 跑起来

```bash
cd billing_service
pip install -r requirements.txt

# 跑测试（26 个）
python -m pytest -q

# 起服务
python -m uvicorn app.main:app --host 127.0.0.1 --port 8765
```

打开 <http://127.0.0.1:8765/> 是演示页：充值 / 扣费 / 配规则，跌破阈值会弹窗。

默认用 SQLite（`billing.db`），生产切 PostgreSQL 只需设 `DATABASE_URL`。
PostgreSQL 下 `_lock_wallet` 会自动启用 `SELECT ... FOR UPDATE`。

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/wallet/{user_id}/balance` | 余额（可用 / 冻结） |
| POST | `/api/wallet/recharge` | 充值 |
| POST | `/api/wallet/consume` | 直接扣费 |
| POST | `/api/wallet/hold` | 预扣（冻结） |
| POST | `/api/wallet/hold/{hold_request_id}/settle` | 结算，`amount` 省略则全额；小于预扣额时差额退回 |
| POST | `/api/wallet/hold/{hold_request_id}/void` | 释放，业务失败时原路退回 |
| GET | `/api/wallet/{user_id}/reconcile` | **对账**：分录重算 vs 物化余额，`balanced` 必须为 `true` |
| POST | `/api/alerts/rules` | 新增/更新提醒规则 |
| GET | `/api/alerts/{user_id}/status` | 轮询兜底，含 `low_balance` 标记 |
| POST | `/api/alerts/scan` | 定时兜底扫描入口（生产由 Cron 调） |
| WS | `/ws/wallet/{user_id}` | 建连推 `hello` 快照，之后**只在跨阈值时推** |

写接口的 `request_id` 必填作幂等键。金额一律是**整数「分」**。

状态码：余额不足 `402`，幂等键参数冲突 `400`，预扣单状态不允许 `409`。

## 提醒规则

- 三级：`info` / `warning` / `critical`
- 两种阈值：`absolute`（绝对金额，分）/ `percentage`（万分比 bps，相对本账期授予额度）
  —— 后者对「充值 500」和「充值 50000」的人更合理
- 触发条件 `<=`，重新武装条件 `>`，避免在阈值线上反复抖动
- 同级别 60s 节流；**重新武装时会清掉节流计时**，否则用户充值后再次跌破会被吞掉

WebSocket 三个刻意设计：建连先推快照、离线不补发（重连只给当前值）、按 `user_id` 隔离；
服务端 25s 心跳。

## 上生产前还要做的

- [ ] 换 PostgreSQL + Alembic 迁移（现在用 `create_all`）
- [ ] 多副本部署时 WebSocket 广播改走 Redis Pub/Sub
- [ ] 过期预扣单的自动释放（`holds.expires_at` 已预留，需配定时任务）
- [ ] 支付渠道接入（微信 / 支付宝 / Stripe），充值前先落 `system:deposit`
- [ ] 定期跑 `reconcile` 做对账告警
- [ ] 接入鉴权（当前 `user_id` 由调用方传，未做身份校验）

## 目录

```
app/
  models.py          六张表：wallets / transactions / ledger_entries / holds / alert_rules / alert_states
  db.py              引擎与会话
  services/
    ledger.py        双式记账 + 幂等 + 预扣三段式 + 对账
    alerts.py        armed/sent 状态机
    ws.py            WebSocket 推送中心
  api/
    wallet.py        钱包路由
    alerts.py        提醒规则路由 + WS 端点
  static/demo.html   演示页
tests/
  test_ledger.py     18 个：记账平衡、幂等、预扣、并发不刷穿、对账
  test_alerts.py     8 个：只弹一次、重新武装、分级、占比阈值
```

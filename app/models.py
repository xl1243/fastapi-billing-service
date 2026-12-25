"""数据库模型：钱包 / 分录 / 交易 / 预扣单 / 提醒规则 / 提醒状态。

设计要点（对应调研报告「必须照抄的四个设计」）：
1. 双式记账：任何一笔交易至少产生两条 LedgerEntry，且 CREDIT 合计 == DEBIT 合计；
   Wallet 上的 available / frozen 只是物化快读字段，真实余额可由分录重算（对账）。
2. 预扣—结算—释放：Hold 表承载三段式状态机（HELD → SETTLED / VOIDED）。
3. 幂等：Transaction.request_id 唯一索引，命中即回放首次结果。
4. 金额一律用 int 存「分」，禁止 float 累加。
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import DateTime, UniqueConstraint
from sqlmodel import Field, SQLModel


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Wallet(SQLModel, table=True):
    """钱包物化表：只做快读，权威余额在 LedgerEntry。"""

    __tablename__ = "wallets"

    id: Optional[int] = Field(default=None, primary_key=True)
    user_id: str = Field(index=True, unique=True, max_length=64)
    currency: str = Field(default="CNY", max_length=8)
    # 单位：分。available=可用余额，frozen=预扣冻结中的金额
    available: int = Field(default=0)
    frozen: int = Field(default=0)
    # 本账期累计授予额度（充值 + 赠送），供 percentage 阈值使用
    period_granted: int = Field(default=0)
    version: int = Field(default=0)
    created_at: datetime = Field(default_factory=utcnow, sa_type=DateTime(timezone=True))
    updated_at: datetime = Field(default_factory=utcnow, sa_type=DateTime(timezone=True))


class Transaction(SQLModel, table=True):
    """交易头：幂等键 request_id 唯一，result_json 用于幂等回放。"""

    __tablename__ = "transactions"

    id: Optional[int] = Field(default=None, primary_key=True)
    request_id: str = Field(index=True, unique=True, max_length=128)
    user_id: str = Field(index=True, max_length=64)
    type: str = Field(max_length=16)  # RECHARGE / CONSUME / HOLD / SETTLE / VOID
    status: str = Field(default="PENDING", max_length=16)  # PENDING / SUCCEEDED / FAILED
    amount: int = Field(default=0)  # 分
    ref: Optional[str] = Field(default=None, max_length=128)  # 业务单号（订单号/任务号）
    result_json: Optional[str] = Field(default=None)
    created_at: datetime = Field(default_factory=utcnow, sa_type=DateTime(timezone=True))


class LedgerEntry(SQLModel, table=True):
    """分录：双式记账的最小单位。

    account 命名：
      - wallet:{wallet_id}:available
      - wallet:{wallet_id}:frozen
      - system:deposit   （充值资金来源）
      - system:revenue   （平台收入）
    direction: DEBIT（减少该账户余额） / CREDIT（增加该账户余额）
    同一 transaction_id 下 sum(CREDIT) 必须等于 sum(DEBIT)。
    """

    __tablename__ = "ledger_entries"
    __table_args__ = (
        UniqueConstraint("transaction_id", "account", "direction", name="uq_entry_tx_account_dir"),
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    transaction_id: int = Field(foreign_key="transactions.id", index=True)
    wallet_id: Optional[int] = Field(default=None, index=True)
    account: str = Field(max_length=64, index=True)
    direction: str = Field(max_length=8)  # DEBIT / CREDIT
    amount: int = Field()  # 恒为正数
    balance_after: Optional[int] = Field(default=None)  # 仅钱包账户有值
    created_at: datetime = Field(default_factory=utcnow, sa_type=DateTime(timezone=True))


class Hold(SQLModel, table=True):
    """预扣单：HELD → SETTLED / VOIDED，状态迁移用条件 UPDATE 防并发双结算。"""

    __tablename__ = "holds"

    id: Optional[int] = Field(default=None, primary_key=True)
    request_id: str = Field(index=True, unique=True, max_length=128)
    user_id: str = Field(index=True, max_length=64)
    wallet_id: int = Field(foreign_key="wallets.id", index=True)
    amount: int = Field()  # 预扣金额（分）
    settled_amount: int = Field(default=0)  # 实际结算金额（分）
    status: str = Field(default="HELD", max_length=16, index=True)
    ref: Optional[str] = Field(default=None, max_length=128)
    expires_at: Optional[datetime] = Field(default=None, sa_type=DateTime(timezone=True))
    created_at: datetime = Field(default_factory=utcnow, sa_type=DateTime(timezone=True))
    closed_at: Optional[datetime] = Field(default=None, sa_type=DateTime(timezone=True))


class AlertRule(SQLModel, table=True):
    """余额提醒规则：支持三级 + 两种阈值类型。

    threshold_type:
      - absolute   : threshold_value 为「分」
      - percentage : threshold_value 为「万分比 bps」，相对本账期授予额度
    """

    __tablename__ = "alert_rules"
    __table_args__ = (
        UniqueConstraint("user_id", "level", name="uq_rule_user_level"),
    )

    id: Optional[int] = Field(default=None, primary_key=True)
    user_id: str = Field(index=True, max_length=64)
    level: str = Field(max_length=16)  # info / warning / critical
    threshold_type: str = Field(default="absolute", max_length=16)
    threshold_value: int = Field(default=0)
    enabled: bool = Field(default=True)
    created_at: datetime = Field(default_factory=utcnow, sa_type=DateTime(timezone=True))


class AlertState(SQLModel, table=True):
    """提醒状态：armed 表示「已武装」，跨阈值时才发一次；回到阈值之上重新武装。

    去重标记落库而不是放内存，重启/多副本都不丢。
    """

    __tablename__ = "alert_states"

    id: Optional[int] = Field(default=None, primary_key=True)
    rule_id: int = Field(foreign_key="alert_rules.id", index=True, unique=True)
    user_id: str = Field(index=True, max_length=64)
    armed: bool = Field(default=True)
    last_sent_at: Optional[datetime] = Field(default=None, sa_type=DateTime(timezone=True))
    last_balance: Optional[int] = Field(default=None)
    updated_at: datetime = Field(default_factory=utcnow, sa_type=DateTime(timezone=True))

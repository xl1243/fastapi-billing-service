"""余额阈值提醒：armed/sent 状态机 + 分级 + 两种阈值类型。

核心规则（照抄 FlexPrice / Itegro / LiCO 的共同做法）：
- 不写 `if balance < threshold: 弹窗`。只在「状态迁移」时提醒一次；
- 余额持续低位不再重复弹；
- 充值回到阈值之上才重新武装（armed=True）；
- 去重标记落库（alert_states），不靠内存，重启/多副本都不丢；
- 触发条件用 <=，重新武装用 >，避免在阈值线上反复抖动。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from sqlmodel import Session, select

from app.models import AlertRule, AlertState, Wallet, utcnow

LEVEL_ORDER = {"info": 0, "warning": 1, "critical": 2}

# 同级别最小发送间隔（秒），防止多条规则同时触发造成刷屏
THROTTLE_SECONDS = 60


def _as_aware(dt: Optional[datetime]) -> Optional[datetime]:
    """SQLite 取回的 datetime 会丢掉 tzinfo，统一补回 UTC 才能做差值。"""
    if dt is None:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def _resolve_threshold(rule: AlertRule, wallet: Wallet) -> int:
    """把规则换算成「分」的绝对阈值。"""
    if rule.threshold_type == "percentage":
        # threshold_value 为万分比 bps，相对本账期授予额度
        base = wallet.period_granted
        return base * rule.threshold_value // 10000
    return rule.threshold_value


def _get_or_create_state(session: Session, rule: AlertRule) -> AlertState:
    state = session.exec(select(AlertState).where(AlertState.rule_id == rule.id)).first()
    if state:
        return state
    state = AlertState(rule_id=rule.id, user_id=rule.user_id, armed=True)
    session.add(state)
    session.flush()
    return state


def upsert_rule(
    session: Session,
    user_id: str,
    level: str,
    threshold_type: str,
    threshold_value: int,
    enabled: bool = True,
) -> AlertRule:
    if level not in LEVEL_ORDER:
        raise ValueError(f"level 必须是 {list(LEVEL_ORDER)} 之一")
    if threshold_type not in ("absolute", "percentage"):
        raise ValueError("threshold_type 必须是 absolute 或 percentage")

    rule = session.exec(
        select(AlertRule).where(AlertRule.user_id == user_id, AlertRule.level == level)
    ).first()
    if rule:
        rule.threshold_type = threshold_type
        rule.threshold_value = threshold_value
        rule.enabled = enabled
    else:
        rule = AlertRule(
            user_id=user_id,
            level=level,
            threshold_type=threshold_type,
            threshold_value=threshold_value,
            enabled=enabled,
        )
        session.add(rule)
    session.commit()
    session.refresh(rule)
    return rule


def evaluate(session: Session, user_id: str) -> list[dict[str, Any]]:
    """评估所有启用规则，返回本次需要推送的事件（可能为空）。

    必须在余额变更后调用；返回的每个事件都代表一次真实的状态迁移。
    """
    wallet = session.exec(select(Wallet).where(Wallet.user_id == user_id)).first()
    if wallet is None:
        return []

    rules = session.exec(
        select(AlertRule).where(AlertRule.user_id == user_id, AlertRule.enabled == True)  # noqa: E712
    ).all()
    if not rules:
        return []

    now = utcnow()
    events: list[dict[str, Any]] = []
    last_sent_by_level: dict[str, Any] = {}

    for rule in sorted(rules, key=lambda r: LEVEL_ORDER.get(r.level, 99)):
        state = _get_or_create_state(session, rule)
        threshold = _resolve_threshold(rule, wallet)

        if wallet.available <= threshold:
            if state.armed:
                # 同级别节流
                last = _as_aware(last_sent_by_level.get(rule.level) or state.last_sent_at)
                if last and now - last < timedelta(seconds=THROTTLE_SECONDS):
                    state.armed = False
                    state.last_balance = wallet.available
                    state.updated_at = now
                    session.add(state)
                    continue
                state.armed = False
                state.last_sent_at = now
                state.last_balance = wallet.available
                state.updated_at = now
                session.add(state)
                last_sent_by_level[rule.level] = now
                events.append(
                    {
                        "type": "low_balance",
                        "user_id": user_id,
                        "level": rule.level,
                        "threshold": threshold,
                        "threshold_type": rule.threshold_type,
                        "balance": wallet.available,
                        "currency": wallet.currency,
                        "message": (
                            f"余额 {wallet.available / 100:.2f} 元，已低于"
                            f"{rule.level} 阈值 {threshold / 100:.2f} 元"
                        ),
                        "at": now.isoformat(),
                    }
                )
            else:
                # 已发送过且余额仍在低位：保持沉默，只更新观测值
                state.last_balance = wallet.available
                state.updated_at = now
                session.add(state)
        else:
            # 回到阈值之上：重新武装，下次跌破会再提醒。
            # 同时清掉节流计时 —— 用户是充值后才回到阈值之上的，
            # 之后再次跌破属于新的状态迁移，不该被上一轮的 60s 节流吞掉。
            if not state.armed:
                state.armed = True
                state.last_sent_at = None
            state.last_balance = wallet.available
            state.updated_at = now
            session.add(state)

    session.commit()
    return events


def scan_all(session: Session) -> list[dict[str, Any]]:
    """定时兜底扫描：覆盖「扣费没走本服务」等漏评路径。"""
    user_ids = session.exec(select(AlertRule.user_id).distinct()).all()
    events: list[dict[str, Any]] = []
    for uid in user_ids:
        events.extend(evaluate(session, uid))
    return events


def current_status(session: Session, user_id: str) -> dict[str, Any]:
    """给前端轮询兜底用：返回当前余额和各规则的武装状态。"""
    wallet = session.exec(select(Wallet).where(Wallet.user_id == user_id)).first()
    if wallet is None:
        return {"user_id": user_id, "balance": 0, "low_balance": False, "rules": []}

    rules = session.exec(
        select(AlertRule).where(AlertRule.user_id == user_id, AlertRule.enabled == True)  # noqa: E712
    ).all()

    items = []
    low = False
    for rule in rules:
        state = session.exec(select(AlertState).where(AlertState.rule_id == rule.id)).first()
        threshold = _resolve_threshold(rule, wallet)
        below = wallet.available <= threshold
        low = low or below
        items.append(
            {
                "level": rule.level,
                "threshold": threshold,
                "threshold_type": rule.threshold_type,
                "below": below,
                "armed": state.armed if state else True,
                "last_sent_at": (
                    _as_aware(state.last_sent_at).isoformat()
                    if state and state.last_sent_at
                    else None
                ),
            }
        )

    return {
        "user_id": user_id,
        "balance": wallet.available,
        "frozen": wallet.frozen,
        "currency": wallet.currency,
        "low_balance": low,
        "rules": items,
    }

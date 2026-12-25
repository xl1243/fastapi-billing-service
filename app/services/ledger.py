"""账本核心服务：双式记账 + 幂等 + 预扣/结算/释放。

所有写操作遵循同一套骨架：
  1. 幂等键命中 → 直接回放首次结果（不再动账本）；
  2. 取钱包行锁（PG 用 SELECT ... FOR UPDATE）；
  3. 余额校验 + 条件 UPDATE（affected rows != 1 立即失败）；
  4. 写分录，CREDIT 合计必须 == DEBIT 合计，否则整事务回滚；
  5. 提交后触发阈值评估（armed/sent 状态机）。
"""

from __future__ import annotations

import json
from typing import Any, Optional

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlmodel import Session, select

from app.models import Hold, LedgerEntry, Transaction, Wallet, utcnow

DEBIT = "DEBIT"
CREDIT = "CREDIT"


class LedgerError(Exception):
    """业务异常基类。"""


class InsufficientBalance(LedgerError):
    pass


class IdempotencyConflict(LedgerError):
    """同一 request_id 但请求参数与首次不一致。"""


class HoldStateError(LedgerError):
    """预扣单状态不允许该操作（已结算/已释放/不存在）。"""


class RequestInFlight(LedgerError):
    """同一 request_id 的首次请求还在处理中，尚未产生结果；调用方应重试。"""


# ---------------------------------------------------------------- 钱包


def ensure_wallet(session: Session, user_id: str, currency: str = "CNY") -> Wallet:
    """懒创建钱包。幂等键用 user_id，冲突时回滚重查，避免并发重复建。"""
    wallet = session.exec(select(Wallet).where(Wallet.user_id == user_id)).first()
    if wallet:
        return wallet

    wallet = Wallet(user_id=user_id, currency=currency)
    session.add(wallet)
    try:
        session.commit()
    except IntegrityError:
        # 另一个并发请求刚建好：回滚后重查即可，不能报错也不能建第二条
        session.rollback()
        wallet = session.exec(select(Wallet).where(Wallet.user_id == user_id)).one()
    session.refresh(wallet)
    return wallet


def _lock_wallet(session: Session, wallet_id: int) -> Wallet:
    """取行锁。PostgreSQL 走 FOR UPDATE，SQLite 序列化写事务。"""
    stmt = select(Wallet).where(Wallet.id == wallet_id)
    if session.bind is not None and session.bind.dialect.name != "sqlite":
        stmt = stmt.with_for_update()
    wallet = session.exec(stmt).one()
    return wallet


def get_balance(session: Session, user_id: str) -> dict[str, Any]:
    wallet = ensure_wallet(session, user_id)
    return {
        "user_id": user_id,
        "currency": wallet.currency,
        "available": wallet.available,
        "frozen": wallet.frozen,
        "total": wallet.available + wallet.frozen,
        "version": wallet.version,
    }


# ---------------------------------------------------------------- 幂等


def _replay(session: Session, request_id: str, fingerprint: dict[str, Any]) -> Optional[dict[str, Any]]:
    """命中幂等键则回放首次结果；参数不一致视为冲突。"""
    tx = session.exec(
        select(Transaction).where(Transaction.request_id == request_id)
    ).first()
    if tx is None:
        return None
    if tx.type != fingerprint["type"] or tx.amount != fingerprint["amount"]:
        raise IdempotencyConflict(
            f"request_id={request_id} 已被 {tx.type}/{tx.amount} 使用，与本次 "
            f"{fingerprint['type']}/{fingerprint['amount']} 冲突"
        )
    if tx.status != "SUCCEEDED" or not tx.result_json:
        # 首次请求还没提交完：不能回放空结果，让调用方重试
        raise RequestInFlight(f"request_id={request_id} 正在处理中，请稍后重试")
    result = json.loads(tx.result_json)
    result["idempotent_replay"] = True
    return result


def _begin_tx(
    session: Session,
    request_id: str,
    user_id: str,
    type_: str,
    amount: int,
    ref: Optional[str] = None,
) -> Transaction:
    tx = Transaction(
        request_id=request_id,
        user_id=user_id,
        type=type_,
        amount=amount,
        ref=ref,
        status="PENDING",
    )
    session.add(tx)
    session.flush()  # 拿到 tx.id，同时让唯一索引冲突尽早暴露
    return tx


def _begin_or_replay(
    session: Session,
    request_id: str,
    user_id: str,
    type_: str,
    amount: int,
    ref: Optional[str] = None,
) -> tuple[Optional[Transaction], Optional[dict[str, Any]]]:
    """开事务头；撞唯一索引说明有并发同键请求抢先，回滚后回放它的结果。

    开头那次 _replay 只挡得住「已提交」的重复，挡不住「正在路上」的并发，
    这一层才是真正让并发同键只扣一次的保证。
    """
    try:
        return _begin_tx(session, request_id, user_id, type_, amount, ref), None
    except IntegrityError:
        session.rollback()
        replay = _replay(session, request_id, {"type": type_, "amount": amount})
        if replay:
            return None, replay
        raise


def _finish_tx(session: Session, tx: Transaction, result: dict[str, Any]) -> None:
    tx.status = "SUCCEEDED"
    tx.result_json = json.dumps(result, ensure_ascii=False)
    session.add(tx)


# ---------------------------------------------------------------- 分录


def _post_entries(session: Session, tx_id: int, entries: list[dict[str, Any]]) -> None:
    """写入分录并强制校验借贷平衡——不平衡直接抛错，整事务回滚。"""
    debit = sum(e["amount"] for e in entries if e["direction"] == DEBIT)
    credit = sum(e["amount"] for e in entries if e["direction"] == CREDIT)
    if debit != credit:
        raise LedgerError(f"分录不平：DEBIT={debit} CREDIT={credit}，拒绝入账")

    for e in entries:
        session.add(
            LedgerEntry(
                transaction_id=tx_id,
                wallet_id=e.get("wallet_id"),
                account=e["account"],
                direction=e["direction"],
                amount=e["amount"],
                balance_after=e.get("balance_after"),
            )
        )


def _apply_available(session: Session, wallet_id: int, delta: int) -> int:
    """原子增减可用余额。delta<0 时带 available >= -delta 条件，撞穿即 affected=0。"""
    if delta == 0:
        return _lock_wallet(session, wallet_id).available
    if delta > 0:
        stmt = (
            update(Wallet)
            .where(Wallet.id == wallet_id)
            .values(
                available=Wallet.available + delta,
                version=Wallet.version + 1,
                updated_at=utcnow(),
            )
        )
    else:
        stmt = (
            update(Wallet)
            .where(Wallet.id == wallet_id, Wallet.available >= -delta)
            .values(
                available=Wallet.available + delta,
                version=Wallet.version + 1,
                updated_at=utcnow(),
            )
        )
    result = session.execute(stmt)
    if result.rowcount != 1:
        raise InsufficientBalance("可用余额不足")
    return session.exec(select(Wallet.available).where(Wallet.id == wallet_id)).one()


def _apply_frozen(session: Session, wallet_id: int, delta: int) -> int:
    """原子增减冻结余额。delta<0 时带 frozen >= -delta 条件。"""
    if delta == 0:
        return _lock_wallet(session, wallet_id).frozen
    if delta > 0:
        stmt = (
            update(Wallet)
            .where(Wallet.id == wallet_id)
            .values(frozen=Wallet.frozen + delta, version=Wallet.version + 1, updated_at=utcnow())
        )
    else:
        stmt = (
            update(Wallet)
            .where(Wallet.id == wallet_id, Wallet.frozen >= -delta)
            .values(frozen=Wallet.frozen + delta, version=Wallet.version + 1, updated_at=utcnow())
        )
    result = session.execute(stmt)
    if result.rowcount != 1:
        raise LedgerError("冻结余额不足，账本状态可能已损坏")
    return session.exec(select(Wallet.frozen).where(Wallet.id == wallet_id)).one()


def _acc(wallet_id: int, bucket: str) -> str:
    return f"wallet:{wallet_id}:{bucket}"


# ---------------------------------------------------------------- 业务操作


def recharge(
    session: Session,
    user_id: str,
    amount: int,
    request_id: str,
    ref: Optional[str] = None,
) -> dict[str, Any]:
    """充值：system:deposit 借方 → wallet:available 贷方。"""
    if amount <= 0:
        raise LedgerError("金额必须为正整数（分）")

    replay = _replay(session, request_id, {"type": "RECHARGE", "amount": amount})
    if replay:
        return replay

    wallet = ensure_wallet(session, user_id)
    _lock_wallet(session, wallet.id)

    tx, replay = _begin_or_replay(session, request_id, user_id, "RECHARGE", amount, ref)
    if replay:
        return replay
    assert tx is not None
    balance = _apply_available(session, wallet.id, amount)
    session.execute(
        update(Wallet).where(Wallet.id == wallet.id).values(period_granted=Wallet.period_granted + amount)
    )

    _post_entries(
        session,
        tx.id,
        [
            {"account": "system:deposit", "direction": DEBIT, "amount": amount},
            {
                "account": _acc(wallet.id, "available"),
                "direction": CREDIT,
                "amount": amount,
                "wallet_id": wallet.id,
                "balance_after": balance,
            },
        ],
    )

    result = {
        "transaction_id": tx.id,
        "type": "RECHARGE",
        "user_id": user_id,
        "amount": amount,
        "available": balance,
        "idempotent_replay": False,
    }
    _finish_tx(session, tx, result)
    session.commit()
    return result


def consume(
    session: Session,
    user_id: str,
    amount: int,
    request_id: str,
    ref: Optional[str] = None,
) -> dict[str, Any]:
    """直接扣费（无需预扣的场景）：wallet:available 借方 → system:revenue 贷方。"""
    if amount <= 0:
        raise LedgerError("金额必须为正整数（分）")

    replay = _replay(session, request_id, {"type": "CONSUME", "amount": amount})
    if replay:
        return replay

    wallet = ensure_wallet(session, user_id)
    _lock_wallet(session, wallet.id)

    tx, replay = _begin_or_replay(session, request_id, user_id, "CONSUME", amount, ref)
    if replay:
        return replay
    assert tx is not None
    balance = _apply_available(session, wallet.id, -amount)

    _post_entries(
        session,
        tx.id,
        [
            {
                "account": _acc(wallet.id, "available"),
                "direction": DEBIT,
                "amount": amount,
                "wallet_id": wallet.id,
                "balance_after": balance,
            },
            {"account": "system:revenue", "direction": CREDIT, "amount": amount},
        ],
    )

    result = {
        "transaction_id": tx.id,
        "type": "CONSUME",
        "user_id": user_id,
        "amount": amount,
        "available": balance,
        "idempotent_replay": False,
    }
    _finish_tx(session, tx, result)
    session.commit()
    return result


def hold(
    session: Session,
    user_id: str,
    amount: int,
    request_id: str,
    ref: Optional[str] = None,
    expires_in: int = 900,
) -> dict[str, Any]:
    """预扣（冻结）：available 借方 → frozen 贷方。失败路径必须走 void 释放。"""
    if amount <= 0:
        raise LedgerError("金额必须为正整数（分）")

    replay = _replay(session, request_id, {"type": "HOLD", "amount": amount})
    if replay:
        return replay

    wallet = ensure_wallet(session, user_id)
    _lock_wallet(session, wallet.id)

    tx, replay = _begin_or_replay(session, request_id, user_id, "HOLD", amount, ref)
    if replay:
        return replay
    assert tx is not None
    available = _apply_available(session, wallet.id, -amount)
    frozen = _apply_frozen(session, wallet.id, amount)

    _post_entries(
        session,
        tx.id,
        [
            {
                "account": _acc(wallet.id, "available"),
                "direction": DEBIT,
                "amount": amount,
                "wallet_id": wallet.id,
                "balance_after": available,
            },
            {
                "account": _acc(wallet.id, "frozen"),
                "direction": CREDIT,
                "amount": amount,
                "wallet_id": wallet.id,
                "balance_after": frozen,
            },
        ],
    )

    from datetime import timedelta

    hold_obj = Hold(
        request_id=request_id,
        user_id=user_id,
        wallet_id=wallet.id,
        amount=amount,
        status="HELD",
        ref=ref,
        expires_at=utcnow() + timedelta(seconds=expires_in),
    )
    session.add(hold_obj)
    session.flush()

    result = {
        "transaction_id": tx.id,
        "hold_id": hold_obj.id,
        "type": "HOLD",
        "user_id": user_id,
        "amount": amount,
        "available": available,
        "frozen": frozen,
        "status": "HELD",
        "idempotent_replay": False,
    }
    _finish_tx(session, tx, result)
    session.commit()
    return result


def _load_active_hold(session: Session, hold_request_id: str, user_id: str) -> Hold:
    hold_obj = session.exec(
        select(Hold).where(Hold.request_id == hold_request_id, Hold.user_id == user_id)
    ).first()
    if hold_obj is None:
        raise HoldStateError(f"预扣单不存在：{hold_request_id}")
    return hold_obj


def _close_hold(session: Session, hold_id: int, new_status: str, settled: int) -> None:
    """条件 UPDATE 关闭预扣单：只有仍为 HELD 才成功，防并发双结算。"""
    stmt = (
        update(Hold)
        .where(Hold.id == hold_id, Hold.status == "HELD")
        .values(status=new_status, settled_amount=settled, closed_at=utcnow())
    )
    if session.execute(stmt).rowcount != 1:
        raise HoldStateError("预扣单已结算或已释放，不可重复操作")


def settle(
    session: Session,
    user_id: str,
    hold_request_id: str,
    request_id: str,
    amount: Optional[int] = None,
) -> dict[str, Any]:
    """结算：frozen 借方 → system:revenue 贷方。amount 省略则全额结算。

    amount < 预扣金额时，差额同时从 frozen 退回 available（少用多少退多少）。
    """
    hold_obj = _load_active_hold(session, hold_request_id, user_id)
    settle_amount = hold_obj.amount if amount is None else amount
    if settle_amount < 0 or settle_amount > hold_obj.amount:
        raise LedgerError(f"结算金额 {settle_amount} 超出预扣金额 {hold_obj.amount}")

    replay = _replay(session, request_id, {"type": "SETTLE", "amount": settle_amount})
    if replay:
        return replay

    _lock_wallet(session, hold_obj.wallet_id)
    tx, replay = _begin_or_replay(
        session, request_id, user_id, "SETTLE", settle_amount, hold_request_id
    )
    if replay:
        return replay
    assert tx is not None

    _close_hold(session, hold_obj.id, "SETTLED", settle_amount)

    entries: list[dict[str, Any]] = []
    frozen = _apply_frozen(session, hold_obj.wallet_id, -hold_obj.amount)
    entries.append(
        {
            "account": _acc(hold_obj.wallet_id, "frozen"),
            "direction": DEBIT,
            "amount": hold_obj.amount,
            "wallet_id": hold_obj.wallet_id,
            "balance_after": frozen,
        }
    )
    if settle_amount > 0:
        entries.append(
            {"account": "system:revenue", "direction": CREDIT, "amount": settle_amount}
        )
    refund = hold_obj.amount - settle_amount
    available = None
    if refund > 0:
        available = _apply_available(session, hold_obj.wallet_id, refund)
        entries.append(
            {
                "account": _acc(hold_obj.wallet_id, "available"),
                "direction": CREDIT,
                "amount": refund,
                "wallet_id": hold_obj.wallet_id,
                "balance_after": available,
            }
        )

    _post_entries(session, tx.id, entries)

    result = {
        "transaction_id": tx.id,
        "type": "SETTLE",
        "user_id": user_id,
        "hold_request_id": hold_request_id,
        "settled": settle_amount,
        "refunded": refund,
        "status": "SETTLED",
        "idempotent_replay": False,
    }
    _finish_tx(session, tx, result)
    session.commit()
    return result


def void(session: Session, user_id: str, hold_request_id: str, request_id: str) -> dict[str, Any]:
    """释放（业务失败时原路退回）：frozen 借方 → available 贷方。"""
    hold_obj = _load_active_hold(session, hold_request_id, user_id)

    replay = _replay(session, request_id, {"type": "VOID", "amount": hold_obj.amount})
    if replay:
        return replay

    _lock_wallet(session, hold_obj.wallet_id)
    tx, replay = _begin_or_replay(
        session, request_id, user_id, "VOID", hold_obj.amount, hold_request_id
    )
    if replay:
        return replay
    assert tx is not None

    _close_hold(session, hold_obj.id, "VOIDED", 0)

    frozen = _apply_frozen(session, hold_obj.wallet_id, -hold_obj.amount)
    available = _apply_available(session, hold_obj.wallet_id, hold_obj.amount)

    _post_entries(
        session,
        tx.id,
        [
            {
                "account": _acc(hold_obj.wallet_id, "frozen"),
                "direction": DEBIT,
                "amount": hold_obj.amount,
                "wallet_id": hold_obj.wallet_id,
                "balance_after": frozen,
            },
            {
                "account": _acc(hold_obj.wallet_id, "available"),
                "direction": CREDIT,
                "amount": hold_obj.amount,
                "wallet_id": hold_obj.wallet_id,
                "balance_after": available,
            },
        ],
    )

    result = {
        "transaction_id": tx.id,
        "type": "VOID",
        "user_id": user_id,
        "hold_request_id": hold_request_id,
        "refunded": hold_obj.amount,
        "available": available,
        "status": "VOIDED",
        "idempotent_replay": False,
    }
    _finish_tx(session, tx, result)
    session.commit()
    return result


# ---------------------------------------------------------------- 对账


def reconcile(session: Session, user_id: str) -> dict[str, Any]:
    """用分录重算余额，与物化字段比对。差值不为 0 说明账本被绕过。"""
    wallet = ensure_wallet(session, user_id)
    entries = session.exec(
        select(LedgerEntry).where(LedgerEntry.wallet_id == wallet.id)
    ).all()

    computed = {"available": 0, "frozen": 0}
    for e in entries:
        bucket = e.account.rsplit(":", 1)[-1]
        if bucket not in computed:
            continue
        computed[bucket] += e.amount if e.direction == CREDIT else -e.amount

    return {
        "user_id": user_id,
        "materialized": {"available": wallet.available, "frozen": wallet.frozen},
        "computed": computed,
        "diff": {
            "available": wallet.available - computed["available"],
            "frozen": wallet.frozen - computed["frozen"],
        },
        "balanced": wallet.available == computed["available"] and wallet.frozen == computed["frozen"],
        "entries_checked": len(entries),
    }

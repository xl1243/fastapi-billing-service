"""账本核心测试：双式记账、幂等、预扣三段式、并发不刷穿、对账。

跑法：cd billing_service && python -m pytest -q
"""

from __future__ import annotations

import threading

import pytest
from sqlmodel import Session, SQLModel, create_engine, select

from app.models import LedgerEntry, Transaction, Wallet
from app.services import ledger as L


@pytest.fixture()
def session(tmp_path):
    engine = create_engine(
        f"sqlite:///{tmp_path / 'test.db'}", connect_args={"check_same_thread": False}
    )
    SQLModel.metadata.create_all(engine)
    with Session(engine) as s:
        yield s


# ------------------------------------------------------------ 双式记账


def test_recharge_creates_balanced_entries(session):
    L.recharge(session, "u1", 10000, "req-1")

    entries = session.exec(select(LedgerEntry)).all()
    debit = sum(e.amount for e in entries if e.direction == "DEBIT")
    credit = sum(e.amount for e in entries if e.direction == "CREDIT")
    assert debit == credit == 10000

    bal = L.get_balance(session, "u1")
    assert bal["available"] == 10000
    assert bal["frozen"] == 0


def test_consume_moves_to_revenue(session):
    L.recharge(session, "u1", 10000, "r1")
    L.consume(session, "u1", 3000, "c1")

    bal = L.get_balance(session, "u1")
    assert bal["available"] == 7000

    revenue = session.exec(
        select(LedgerEntry).where(LedgerEntry.account == "system:revenue")
    ).all()
    assert sum(e.amount for e in revenue) == 3000


def test_reconcile_balanced(session):
    L.recharge(session, "u1", 10000, "r1")
    L.consume(session, "u1", 2500, "c1")
    L.hold(session, "u1", 1000, "h1")
    L.settle(session, "u1", "h1", "s1", amount=600)

    rep = L.reconcile(session, "u1")
    assert rep["balanced"] is True, rep


# ------------------------------------------------------------ 幂等


def test_idempotent_recharge_no_double_credit(session):
    L.recharge(session, "u1", 5000, "same-key")
    r = L.recharge(session, "u1", 5000, "same-key")

    assert r["idempotent_replay"] is True
    assert L.get_balance(session, "u1")["available"] == 5000
    assert len(session.exec(select(Transaction)).all()) == 1


def test_idempotent_consume_no_double_debit(session):
    L.recharge(session, "u1", 10000, "r1")
    L.consume(session, "u1", 3000, "same")
    L.consume(session, "u1", 3000, "same")

    assert L.get_balance(session, "u1")["available"] == 7000


def test_same_key_different_amount_conflicts(session):
    L.recharge(session, "u1", 5000, "k")
    with pytest.raises(L.IdempotencyConflict):
        L.recharge(session, "u1", 9000, "k")


def test_insufficient_balance_rejected(session):
    L.recharge(session, "u1", 1000, "r1")
    with pytest.raises(L.InsufficientBalance):
        L.consume(session, "u1", 2000, "c1")
    # 失败不留脏数据
    assert L.get_balance(session, "u1")["available"] == 1000
    assert L.reconcile(session, "u1")["balanced"] is True


# ------------------------------------------------------------ 预扣三段式


def test_hold_settle_full(session):
    L.recharge(session, "u1", 10000, "r1")
    h = L.hold(session, "u1", 4000, "h1")

    assert h["available"] == 6000
    assert h["frozen"] == 4000

    L.settle(session, "u1", "h1", "s1")
    bal = L.get_balance(session, "u1")
    assert bal["available"] == 6000
    assert bal["frozen"] == 0
    assert L.reconcile(session, "u1")["balanced"] is True


def test_hold_settle_partial_refunds_difference(session):
    L.recharge(session, "u1", 10000, "r1")
    L.hold(session, "u1", 4000, "h1")
    r = L.settle(session, "u1", "h1", "s1", amount=1500)

    assert r["settled"] == 1500
    assert r["refunded"] == 2500
    bal = L.get_balance(session, "u1")
    assert bal["available"] == 8500  # 6000 + 退回 2500
    assert bal["frozen"] == 0
    assert L.reconcile(session, "u1")["balanced"] is True


def test_hold_void_returns_full_amount(session):
    L.recharge(session, "u1", 10000, "r1")
    L.hold(session, "u1", 4000, "h1")
    L.void(session, "u1", "h1", "v1")

    bal = L.get_balance(session, "u1")
    assert bal["available"] == 10000  # 原路退回
    assert bal["frozen"] == 0
    assert L.reconcile(session, "u1")["balanced"] is True


def test_double_settle_rejected(session):
    L.recharge(session, "u1", 10000, "r1")
    L.hold(session, "u1", 4000, "h1")
    L.settle(session, "u1", "h1", "s1")

    with pytest.raises(L.HoldStateError):
        L.settle(session, "u1", "h1", "s2")


def test_void_after_settle_rejected(session):
    L.recharge(session, "u1", 10000, "r1")
    L.hold(session, "u1", 4000, "h1")
    L.settle(session, "u1", "h1", "s1")

    with pytest.raises(L.HoldStateError):
        L.void(session, "u1", "h1", "v1")


def test_hold_more_than_available_rejected(session):
    L.recharge(session, "u1", 1000, "r1")
    with pytest.raises(L.InsufficientBalance):
        L.hold(session, "u1", 5000, "h1")


# ------------------------------------------------------------ 并发


def test_concurrent_consume_never_goes_negative(tmp_path):
    """20 个线程各扣 1000，余额只有 5000 —— 只能成功 5 笔，绝不刷穿。"""
    engine = create_engine(
        f"sqlite:///{tmp_path / 'conc.db'}", connect_args={"check_same_thread": False}
    )
    SQLModel.metadata.create_all(engine)

    with Session(engine) as s:
        L.recharge(s, "u1", 5000, "r1")

    ok, fail = [], []

    def worker(i: int):
        with Session(engine) as s:
            try:
                L.consume(s, "u1", 1000, f"c-{i}")
                ok.append(i)
            except L.LedgerError:
                fail.append(i)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(ok) == 5, f"成功 {len(ok)} 笔，应为 5"
    assert len(fail) == 15

    with Session(engine) as s:
        bal = L.get_balance(s, "u1")
        assert bal["available"] == 0
        assert bal["available"] >= 0
        assert L.reconcile(s, "u1")["balanced"] is True


def test_concurrent_same_request_id_charges_once(tmp_path):
    """同一 request_id 并发重放 10 次，只能真正扣一次。"""
    engine = create_engine(
        f"sqlite:///{tmp_path / 'idem.db'}", connect_args={"check_same_thread": False}
    )
    SQLModel.metadata.create_all(engine)

    with Session(engine) as s:
        L.recharge(s, "u1", 10000, "r1")

    results = []

    def worker():
        with Session(engine) as s:
            try:
                results.append(L.consume(s, "u1", 3000, "same-key"))
            except L.LedgerError as e:
                results.append({"error": str(e)})

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    with Session(engine) as s:
        bal = L.get_balance(s, "u1")
        assert bal["available"] == 7000, f"余额 {bal['available']}，应为 7000"
        assert L.reconcile(s, "u1")["balanced"] is True


def test_ensure_wallet_no_duplicate(session):
    L.ensure_wallet(session, "u1")
    L.ensure_wallet(session, "u1")
    assert len(session.exec(select(Wallet).where(Wallet.user_id == "u1")).all()) == 1

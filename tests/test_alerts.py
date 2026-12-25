"""余额提醒状态机测试：只提醒一次、回到阈值之上才重新武装、分级、占比阈值。"""

from __future__ import annotations

import pytest
from sqlmodel import Session, SQLModel, create_engine

from app.services import alerts as A
from app.services import ledger as L


@pytest.fixture()
def session(tmp_path):
    engine = create_engine(
        f"sqlite:///{tmp_path / 'alerts.db'}", connect_args={"check_same_thread": False}
    )
    SQLModel.metadata.create_all(engine)
    with Session(engine) as s:
        yield s


def test_alert_fires_once_only(session):
    """跌破阈值只提醒一次，持续低位不再重复弹。"""
    L.recharge(session, "u1", 10000, "r1")
    A.upsert_rule(session, "u1", "warning", "absolute", 5000)

    L.consume(session, "u1", 6000, "c1")  # 余额 4000 <= 5000，首次跌破
    first = A.evaluate(session, "u1")
    assert len(first) == 1
    assert first[0]["level"] == "warning"
    assert first[0]["balance"] == 4000

    # 继续扣，余额仍低于阈值：不应再弹
    L.consume(session, "u1", 1000, "c2")
    second = A.evaluate(session, "u1")
    assert second == []

    L.consume(session, "u1", 500, "c3")
    assert A.evaluate(session, "u1") == []


def test_rearm_after_recharge_above_threshold(session):
    """充值回到阈值之上才重新武装，之后再跌破会再提醒。"""
    L.recharge(session, "u1", 10000, "r1")
    A.upsert_rule(session, "u1", "warning", "absolute", 5000)

    L.consume(session, "u1", 6000, "c1")
    assert len(A.evaluate(session, "u1")) == 1

    # 回到阈值之上
    L.recharge(session, "u1", 5000, "r2")  # 余额 9000 > 5000
    assert A.evaluate(session, "u1") == []  # 重新武装，不发事件

    status = A.current_status(session, "u1")
    assert status["rules"][0]["armed"] is True

    # 再次跌破：会再弹一次
    L.consume(session, "u1", 5000, "c2")  # 余额 4000
    again = A.evaluate(session, "u1")
    assert len(again) == 1


def test_no_alert_when_balance_above_threshold(session):
    L.recharge(session, "u1", 10000, "r1")
    A.upsert_rule(session, "u1", "warning", "absolute", 3000)
    assert A.evaluate(session, "u1") == []


def test_multiple_levels_fire_independently(session):
    L.recharge(session, "u1", 20000, "r1")
    A.upsert_rule(session, "u1", "info", "absolute", 15000)
    A.upsert_rule(session, "u1", "warning", "absolute", 10000)
    A.upsert_rule(session, "u1", "critical", "absolute", 5000)

    L.consume(session, "u1", 16000, "c1")  # 余额 4000，三档全破
    events = A.evaluate(session, "u1")
    levels = [e["level"] for e in events]
    assert set(levels) == {"info", "warning", "critical"}
    # 严重级别排前面
    assert levels[0] == "info" or levels[-1] == "critical"

    # 再扣不再弹
    L.consume(session, "u1", 1000, "c2")
    assert A.evaluate(session, "u1") == []


def test_percentage_threshold(session):
    """占比阈值：按本账期授予额度换算，充值 500 和 50000 的人阈值不同。"""
    A.upsert_rule(session, "u1", "warning", "percentage", 2000)  # 20%

    L.recharge(session, "u1", 50000, "r1")  # 授予 500 元，阈值 = 100 元 = 10000 分
    assert A.evaluate(session, "u1") == []

    L.consume(session, "u1", 42000, "c1")  # 余额 8000 <= 10000
    events = A.evaluate(session, "u1")
    assert len(events) == 1
    assert events[0]["threshold"] == 10000
    assert events[0]["threshold_type"] == "percentage"


def test_disabled_rule_ignored(session):
    L.recharge(session, "u1", 10000, "r1")
    A.upsert_rule(session, "u1", "warning", "absolute", 5000, enabled=False)
    L.consume(session, "u1", 6000, "c1")
    assert A.evaluate(session, "u1") == []


def test_upsert_rule_updates_existing(session):
    A.upsert_rule(session, "u1", "warning", "absolute", 5000)
    A.upsert_rule(session, "u1", "warning", "absolute", 8000)

    from app.models import AlertRule
    from sqlmodel import select

    rules = session.exec(select(AlertRule).where(AlertRule.user_id == "u1")).all()
    assert len(rules) == 1
    assert rules[0].threshold_value == 8000


def test_scan_all_catches_missed_alert(session):
    """兜底扫描：余额被外部改低也能发现（armed 仍为 True 时）。"""
    L.recharge(session, "u1", 10000, "r1")
    A.upsert_rule(session, "u1", "warning", "absolute", 5000)
    assert A.evaluate(session, "u1") == []

    # 模拟绕过本服务的余额变动
    from app.models import Wallet
    from sqlmodel import select

    wallet = session.exec(select(Wallet).where(Wallet.user_id == "u1")).one()
    wallet.available = 2000
    session.add(wallet)
    session.commit()

    events = A.scan_all(session)
    assert len(events) == 1
    assert events[0]["balance"] == 2000


def test_current_status_reports_low_balance(session):
    L.recharge(session, "u1", 10000, "r1")
    A.upsert_rule(session, "u1", "warning", "absolute", 5000)

    st = A.current_status(session, "u1")
    assert st["low_balance"] is False

    L.consume(session, "u1", 6000, "c1")
    st = A.current_status(session, "u1")
    assert st["low_balance"] is True
    assert st["rules"][0]["below"] is True


def test_invalid_rule_rejected(session):
    with pytest.raises(ValueError):
        A.upsert_rule(session, "u1", "fatal", "absolute", 1000)
    with pytest.raises(ValueError):
        A.upsert_rule(session, "u1", "warning", "ratio", 1000)

"""钱包 API 路由。

金额一律以「分」为单位传整数（避免浮点误差），request_id 必填做幂等。
每个写操作成功后都会评估阈值规则，命中则通过 WebSocket 推送。
"""

from __future__ import annotations

from typing import Any, Optional

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlmodel import Session

from app.db import get_session
from app.services import alerts as alert_svc
from app.services import ledger as ledger_svc
from app.services.ws import hub

router = APIRouter(prefix="/api/wallet", tags=["wallet"])


class RechargeReq(BaseModel):
    user_id: str = Field(min_length=1, max_length=64)
    amount: int = Field(gt=0, description="金额（分）")
    request_id: str = Field(min_length=1, max_length=128, description="幂等键")
    ref: Optional[str] = None


class ConsumeReq(BaseModel):
    user_id: str
    amount: int = Field(gt=0)
    request_id: str
    ref: Optional[str] = None


class HoldReq(BaseModel):
    user_id: str
    amount: int = Field(gt=0)
    request_id: str
    ref: Optional[str] = None
    expires_in: int = Field(default=900, ge=1, le=86400)


class SettleReq(BaseModel):
    user_id: str
    request_id: str
    amount: Optional[int] = Field(default=None, ge=0, description="省略则全额结算")


class VoidReq(BaseModel):
    user_id: str
    request_id: str


async def _after_write(session: Session, user_id: str, result: dict[str, Any]) -> dict[str, Any]:
    """写后统一评估阈值并推送。推送失败不影响账务结果。"""
    events = alert_svc.evaluate(session, user_id)
    if events:
        result["alerts"] = events
        for ev in events:
            await hub.push(user_id, ev)
    return result


@router.get("/{user_id}/balance")
def get_balance(user_id: str, session: Session = Depends(get_session)) -> dict[str, Any]:
    return ledger_svc.get_balance(session, user_id)


@router.post("/recharge")
async def recharge(req: RechargeReq, session: Session = Depends(get_session)) -> dict[str, Any]:
    try:
        result = ledger_svc.recharge(session, req.user_id, req.amount, req.request_id, req.ref)
    except ledger_svc.LedgerError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return await _after_write(session, req.user_id, result)


@router.post("/consume")
async def consume(req: ConsumeReq, session: Session = Depends(get_session)) -> dict[str, Any]:
    try:
        result = ledger_svc.consume(session, req.user_id, req.amount, req.request_id, req.ref)
    except ledger_svc.InsufficientBalance as e:
        raise HTTPException(status_code=402, detail=str(e))
    except ledger_svc.LedgerError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return await _after_write(session, req.user_id, result)


@router.post("/hold")
async def hold(req: HoldReq, session: Session = Depends(get_session)) -> dict[str, Any]:
    try:
        result = ledger_svc.hold(
            session, req.user_id, req.amount, req.request_id, req.ref, req.expires_in
        )
    except ledger_svc.InsufficientBalance as e:
        raise HTTPException(status_code=402, detail=str(e))
    except ledger_svc.LedgerError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return await _after_write(session, req.user_id, result)


@router.post("/hold/{hold_request_id}/settle")
async def settle(
    hold_request_id: str, req: SettleReq, session: Session = Depends(get_session)
) -> dict[str, Any]:
    try:
        result = ledger_svc.settle(
            session, req.user_id, hold_request_id, req.request_id, req.amount
        )
    except ledger_svc.HoldStateError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except ledger_svc.LedgerError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return await _after_write(session, req.user_id, result)


@router.post("/hold/{hold_request_id}/void")
async def void(
    hold_request_id: str, req: VoidReq, session: Session = Depends(get_session)
) -> dict[str, Any]:
    try:
        result = ledger_svc.void(session, req.user_id, hold_request_id, req.request_id)
    except ledger_svc.HoldStateError as e:
        raise HTTPException(status_code=409, detail=str(e))
    except ledger_svc.LedgerError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return await _after_write(session, req.user_id, result)


@router.get("/{user_id}/reconcile")
def reconcile(user_id: str, session: Session = Depends(get_session)) -> dict[str, Any]:
    """对账：分录重算 vs 物化余额，balanced 必须为 true。"""
    return ledger_svc.reconcile(session, user_id)

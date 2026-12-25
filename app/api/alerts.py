"""提醒规则 API + WebSocket 端点。"""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field
from sqlmodel import Session

from app.db import get_session
from app.services import alerts as alert_svc
from app.services.ws import heartbeat_loop, hub

router = APIRouter(prefix="/api/alerts", tags=["alerts"])


class RuleReq(BaseModel):
    user_id: str
    level: str = Field(description="info / warning / critical")
    threshold_type: str = Field(default="absolute", description="absolute 或 percentage")
    threshold_value: int = Field(
        ge=0, description="absolute 为分；percentage 为万分比 bps（如 2000 = 20%）"
    )
    enabled: bool = True


@router.post("/rules")
def upsert_rule(req: RuleReq, session: Session = Depends(get_session)) -> dict[str, Any]:
    try:
        rule = alert_svc.upsert_rule(
            session,
            req.user_id,
            req.level,
            req.threshold_type,
            req.threshold_value,
            req.enabled,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {
        "id": rule.id,
        "user_id": rule.user_id,
        "level": rule.level,
        "threshold_type": rule.threshold_type,
        "threshold_value": rule.threshold_value,
        "enabled": rule.enabled,
    }


@router.get("/{user_id}/status")
def status(user_id: str, session: Session = Depends(get_session)) -> dict[str, Any]:
    """轮询兜底：余额低于任一启用阈值时 low_balance=true。"""
    return alert_svc.current_status(session, user_id)


@router.post("/scan")
async def scan(session: Session = Depends(get_session)) -> dict[str, Any]:
    """定时兜底扫描的手动触发入口（生产由 Cron 调）。"""
    events = alert_svc.scan_all(session)
    for ev in events:
        await hub.push(ev["user_id"], ev)
    return {"scanned": True, "events": events}


ws_router = APIRouter()


@ws_router.websocket("/ws/wallet/{user_id}")
async def wallet_ws(websocket: WebSocket, user_id: str) -> None:
    """建连先推 hello 快照（含当前余额），之后只在跨阈值时推。

    离线不补发：重连只给当前值，不回放历史告警。
    """
    await hub.connect(user_id, websocket)
    hb = None
    try:
        with websocket.app.state.session_factory() as session:
            snapshot = alert_svc.current_status(session, user_id)
        await websocket.send_json({"type": "hello", **snapshot})

        hb = asyncio.create_task(heartbeat_loop(websocket))
        while True:
            await websocket.receive_text()  # 客户端任意消息仅用于保活/退出
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        if hb is not None:
            hb.cancel()
        await hub.disconnect(user_id, websocket)

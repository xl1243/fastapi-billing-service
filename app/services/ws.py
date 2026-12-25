"""WebSocket 推送中心。

三个刻意设计（照抄成熟系统）：
- 建连先推 hello 快照（含当前余额），之后只在跨阈值时推 —— 不做增量补发；
- 按 user_id 隔离，一个用户的多端连接各自收到；
- 心跳 25s，防止中间代理掐连接。

多副本部署时广播要改走 Redis Pub/Sub，这里是单进程实现。
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from typing import Any

from fastapi import WebSocket

HEARTBEAT_SECONDS = 25


class AlertHub:
    def __init__(self) -> None:
        self._conns: dict[str, set[WebSocket]] = defaultdict(set)
        self._lock = asyncio.Lock()

    async def connect(self, user_id: str, ws: WebSocket) -> None:
        await ws.accept()
        async with self._lock:
            self._conns[user_id].add(ws)

    async def disconnect(self, user_id: str, ws: WebSocket) -> None:
        async with self._lock:
            self._conns.get(user_id, set()).discard(ws)
            if user_id in self._conns and not self._conns[user_id]:
                del self._conns[user_id]

    async def push(self, user_id: str, payload: dict[str, Any]) -> int:
        """推给该用户所有在线连接，返回成功条数。失败连接直接摘掉。"""
        async with self._lock:
            targets = list(self._conns.get(user_id, set()))
        sent = 0
        for ws in targets:
            try:
                await ws.send_json(payload)
                sent += 1
            except Exception:
                await self.disconnect(user_id, ws)
        return sent

    def online(self, user_id: str) -> int:
        return len(self._conns.get(user_id, set()))


hub = AlertHub()


async def heartbeat_loop(ws: WebSocket) -> None:
    """服务端主动心跳：客户端不用发任何东西。"""
    try:
        while True:
            await asyncio.sleep(HEARTBEAT_SECONDS)
            await ws.send_json({"type": "heartbeat"})
    except asyncio.CancelledError:
        raise
    except Exception:
        return

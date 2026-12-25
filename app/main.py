"""FastAPI 入口。"""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from sqlmodel import Session

from app.api.alerts import router as alerts_router
from app.api.alerts import ws_router
from app.api.wallet import router as wallet_router
from app.db import engine, init_db

BASE_DIR = Path(__file__).resolve().parent


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(
    title="Billing Service",
    description="FastAPI 充值扣费体系 + 余额阈值提醒（自建轻量账本方案）",
    version="0.1.0",
    lifespan=lifespan,
)
app.state.session_factory = lambda: Session(engine)

app.include_router(wallet_router)
app.include_router(alerts_router)
app.include_router(ws_router)

app.mount("/static", StaticFiles(directory=str(BASE_DIR / "static")), name="static")


@app.get("/")
def index():
    return FileResponse(str(BASE_DIR / "static" / "demo.html"))


@app.get("/healthz")
def healthz():
    return {"status": "ok"}

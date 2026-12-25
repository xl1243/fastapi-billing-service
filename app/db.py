"""数据库引擎与会话。

默认用 SQLite 方便本地直接跑；生产切 PostgreSQL 只需改 DATABASE_URL。
PostgreSQL 下会额外启用行级锁（见 ledger.py 的 with_for_update），
SQLite 下靠单写事务 + 条件 UPDATE 的原子性保证不刷穿。
"""

from __future__ import annotations

import os
from collections.abc import Generator

from sqlmodel import Session, SQLModel, create_engine

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./billing.db")

_connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}

engine = create_engine(
    DATABASE_URL,
    echo=False,
    connect_args=_connect_args,
    pool_pre_ping=True,
)


def init_db() -> None:
    """建表。生产环境应改用 Alembic 迁移。"""
    import app.models  # noqa: F401  确保模型注册到 metadata

    SQLModel.metadata.create_all(engine)


def get_session() -> Generator[Session, None, None]:
    with Session(engine) as session:
        yield session

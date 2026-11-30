"""资源争用锁。"""
from __future__ import annotations

import sqlite3
import time
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from auth import current_user
from db import audit, connect, row_to_dict, rows_to_list

router = APIRouter(prefix="/api/locks", tags=["locks"])


class LockBody(BaseModel):
    resource_key: str
    reason: str = ""


def try_acquire(conn, resource_key: str, holder: str, reason: str = "") -> bool:
    """原子抢锁：靠 resource_key UNIQUE 让并发后到者立即败下（而非先查后插的空窗）。"""
    try:
        conn.execute(
            "INSERT INTO resource_locks(resource_key,holder,reason,created_at) VALUES(?,?,?,?)",
            (resource_key, holder, reason, time.time()),
        )
        return True
    except sqlite3.IntegrityError:
        # 已有人持锁：本会话即争用败方
        return False
    except sqlite3.OperationalError as exc:
        # 写锁争用（database is locked / busy）同样视为未取得；其余错误照常抛出
        if "locked" in str(exc) or "busy" in str(exc):
            return False
        raise


def release(conn, resource_key: str, holder: str | None = None) -> None:
    if holder:
        conn.execute(
            "DELETE FROM resource_locks WHERE resource_key=? AND holder=?",
            (resource_key, holder),
        )
    else:
        conn.execute("DELETE FROM resource_locks WHERE resource_key=?", (resource_key,))


def current_holder(conn, resource_key: str):
    return row_to_dict(
        conn.execute(
            "SELECT * FROM resource_locks WHERE resource_key=?", (resource_key,)
        ).fetchone()
    )


@router.get("")
def list_locks(user=Depends(current_user)):
    with connect() as conn:
        return rows_to_list(conn.execute("SELECT * FROM resource_locks ORDER BY id DESC").fetchall())


@router.post("/acquire")
def acquire_lock(body: LockBody, user=Depends(current_user)):
    with connect() as conn:
        ok = try_acquire(conn, body.resource_key, user["username"], body.reason)
        if not ok:
            holder = current_holder(conn, body.resource_key)
            audit(
                conn,
                user["username"],
                "lock.contend",
                body.resource_key,
                f"争用败方；持方={holder['holder'] if holder else '?'}；仅留痕，不挂成功旗",
            )
            conn.commit()
            raise HTTPException(409, f"资源已被占用：{holder['holder'] if holder else '?'}")
        audit(conn, user["username"], "lock.acquire", body.resource_key, body.reason)
        conn.commit()
        return {"ok": True, "resource_key": body.resource_key}


@router.post("/release")
def release_lock(body: LockBody, user=Depends(current_user)):
    with connect() as conn:
        release(conn, body.resource_key, user["username"])
        audit(conn, user["username"], "lock.release", body.resource_key, body.reason)
        conn.commit()
        return {"ok": True}

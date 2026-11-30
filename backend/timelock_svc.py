"""时锁队列。"""
from __future__ import annotations

import time

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from auth import current_user, require_roles
from db import audit, connect, row_to_dict, rows_to_list
from locks import current_holder, release, try_acquire
from policies import assert_proposal_status, assert_queue_status

router = APIRouter(prefix="/api/timelock", tags=["timelock"])

# 锁名：并发入队互斥（同提案入队的正式写互斥）
ENQ_LOCK_NAME = "并发入队互斥"


class QueueIn(BaseModel):
    code: str
    proposal_id: int
    note: str = ""


def _enqueue_lock_key(proposal_id: int) -> str:
    return f"timelock-enqueue:{proposal_id}"


def _active_queue_count(conn, proposal_id: int) -> int:
    return conn.execute(
        "SELECT COUNT(*) FROM timelock_queue WHERE proposal_id=? AND status IN ('queued','ready')",
        (proposal_id,),
    ).fetchone()[0]


def _winner_session(conn, proposal_id: int, key: str, loser: str) -> str:
    """回看争用败方时点名持方（赢家）：以成功入队审计为准，锁现存持方次之。"""
    row = conn.execute(
        "SELECT actor FROM audit_logs WHERE action='timelock.enqueue' AND target=? "
        "ORDER BY id DESC LIMIT 1",
        (key,),
    ).fetchone()
    if row and row["actor"] != loser:
        return row["actor"]
    holder = current_holder(conn, key)
    if holder and holder["holder"] != loser:
        return holder["holder"]
    return row["actor"] if row else "?"


def _record_enqueue_contention(conn, user, proposal_id: int, key: str, reason: str) -> None:
    """争用败方只留痕，零正式写，不挂成功旗。"""
    holder = _winner_session(conn, proposal_id, key, user["username"])
    audit(
        conn,
        user["username"],
        "lock.contend.enqueue",
        key,
        f"锁={ENQ_LOCK_NAME} 败方={user['username']} 持方={holder} 原因={reason} 零正式",
    )
    conn.commit()


@router.get("")
def list_queue(user=Depends(current_user)):
    with connect() as conn:
        rows = rows_to_list(
            conn.execute("SELECT * FROM timelock_queue ORDER BY id DESC").fetchall()
        )
        for r in rows:
            if r["status"] in ("queued", "ready"):
                n = _active_queue_count(conn, r["proposal_id"])
                r["active_count"] = n
                r["conflict"] = n > 1
            else:
                r["active_count"] = 1
                r["conflict"] = False
        return rows


@router.get("/{queue_id}")
def get_queue(queue_id: int, user=Depends(current_user)):
    with connect() as conn:
        row = conn.execute("SELECT * FROM timelock_queue WHERE id=?", (queue_id,)).fetchone()
        if not row:
            raise HTTPException(404, "时锁条目不存在")
        return row_to_dict(row)


@router.post("/enqueue")
def enqueue(body: QueueIn, user=Depends(require_roles("admin", "delegate"))):
    key = _enqueue_lock_key(body.proposal_id)
    held = False
    with connect() as conn:
        # 甲路径：抢「并发入队互斥」——同提案并发入队只允许一路正式写
        held = try_acquire(conn, key, user["username"], "enqueue")
        conn.commit()  # 先落锁，保证竞争方在同一事务外能看到真实冲突
        if not held:
            _record_enqueue_contention(conn, user, body.proposal_id, key, "锁未取得")
            raise HTTPException(409, "入队争用中")
        try:
            prop = conn.execute("SELECT * FROM proposals WHERE id=?", (body.proposal_id,)).fetchone()
            if prop is None:
                raise HTTPException(404, "提案不存在")
            # 同提案已有正式排队行 / 提案已被赢家置为 queued：本会话即争用败方
            already = _active_queue_count(conn, body.proposal_id) > 0 or prop["status"] in (
                "queued",
                "executed",
                "vetoed",
            )
            if already:
                _record_enqueue_contention(conn, user, body.proposal_id, key, "同提案已正式入队")
                raise HTTPException(409, "提案已在时锁队列")
            assert_proposal_status(prop, "passed")
            if conn.execute("SELECT 1 FROM timelock_queue WHERE code=?", (body.code,)).fetchone():
                raise HTTPException(409, "时锁编号已存在")
            council = conn.execute(
                "SELECT * FROM councils WHERE id=?", (prop["council_id"],)
            ).fetchone()
            now = time.time()
            eta = now + council["timelock_secs"]
            cur = conn.execute(
                "INSERT INTO timelock_queue(code,proposal_id,council_id,status,eta_at,queued_at,note) "
                "VALUES(?,?,?,?,?,?,?)",
                (body.code, body.proposal_id, prop["council_id"], "queued", eta, now, body.note),
            )
            conn.execute("UPDATE proposals SET status='queued' WHERE id=?", (body.proposal_id,))
            audit(conn, user["username"], "timelock.enqueue", key, f"code={body.code} eta={eta}")
            conn.commit()
            qid = cur.lastrowid
        finally:
            # 正式写已提交后再放锁，避免竞争方在提交前重新抢到空窗
            release(conn, key, user["username"])
            conn.commit()
        return get_queue(qid, user)


@router.post("/{queue_id}/mark-ready")
def mark_ready(queue_id: int, user=Depends(require_roles("admin", "delegate"))):
    with connect() as conn:
        row = conn.execute("SELECT * FROM timelock_queue WHERE id=?", (queue_id,)).fetchone()
        assert_queue_status(row, "queued")
        if time.time() < row["eta_at"]:
            raise HTTPException(409, "时锁未到期")
        conn.execute("UPDATE timelock_queue SET status='ready' WHERE id=?", (queue_id,))
        audit(conn, user["username"], "timelock.ready", row["code"], "到期可执行")
        conn.commit()
        return get_queue(queue_id, user)


@router.post("/{queue_id}/cancel")
def cancel_queue(queue_id: int, user=Depends(require_roles("admin", "guardian"))):
    with connect() as conn:
        row = conn.execute("SELECT * FROM timelock_queue WHERE id=?", (queue_id,)).fetchone()
        assert_queue_status(row, "queued", "ready")
        conn.execute("UPDATE timelock_queue SET status='cancelled' WHERE id=?", (queue_id,))
        conn.execute(
            "UPDATE proposals SET status='cancelled' WHERE id=? AND status='queued'",
            (row["proposal_id"],),
        )
        audit(conn, user["username"], "timelock.cancel", row["code"], "取消时锁")
        conn.commit()
        return get_queue(queue_id, user)

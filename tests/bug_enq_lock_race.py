"""争用失败测（duel_enq_nolock：两路抢「并发入队互斥」无锁双成）。

未修锁代码上必红：两路会话同时抢入队锁时应当一胜一败；
败方必须零正式写、只留争用痕（可回看、不挂成功旗）。

本测只核入队抢锁争用证据：锁键点名为「并发入队互斥」，
并核对两路会话号都进争用痕、败方无正式行。
"""
from __future__ import annotations

import os
import tempfile
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
os.environ.setdefault("PYTHONPATH", str(ROOT / "backend"))

import db as dbmod  # noqa: E402
from app import app  # noqa: E402

DB = Path(tempfile.gettempdir()) / "voteseal_bug_enq_race.db"

LOCK_NAME = "并发入队互斥"


def duel_enq_nolock(client, session_a, session_b, proposal_id, code_a, code_b):
    """同提案入队并发抢锁（争用例程）：fence 同时放行两路会话。

    返回 {code: (status, body)} 以及两路会话号，供核销争用痕。
    """
    fence = threading.Barrier(2)
    out: dict[str, tuple[int, str]] = {}

    def fire(code, headers):
        fence.wait()
        r = client.post(
            "/api/timelock/enqueue", headers=headers, json={"code": code, "proposal_id": proposal_id}
        )
        out[code] = (r.status_code, r.text)

    ta = threading.Thread(target=fire, args=(code_a, session_a))
    tb = threading.Thread(target=fire, args=(code_b, session_b))
    ta.start()
    tb.start()
    ta.join()
    tb.join()
    return out


@pytest.fixture(scope="module")
def client():
    dbmod.DB_PATH = DB
    if DB.exists():
        DB.unlink()
    dbmod.init_db()
    with TestClient(app) as c:
        yield c


def _login(c, user, password):
    r = c.post("/api/auth/login", json={"username": user, "password": password})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['token']}"}


def _passed_proposal(code):
    with dbmod.connect() as conn:
        cur = conn.execute(
            "INSERT INTO proposals(code,council_id,snapshot_id,title,body,calldata_digest,status,author,created_at,note) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (code, 1, 1, "抢锁争用", "b", "cd_enq_race", "passed", "admin", time.time(), ""),
        )
        conn.commit()
        return cur.lastrowid


def _contention_trail(proposal_id):
    """回看争用痕：读锁台审计里与入队抢锁相关的记录。"""
    with dbmod.connect() as conn:
        return [
            dict(r)
            for r in conn.execute(
                "SELECT actor, action, target, detail FROM audit_logs "
                "WHERE target=? AND action LIKE 'lock.contend%' ORDER BY id",
                (f"timelock-enqueue:{proposal_id}",),
            ).fetchall()
        ]


def test_duel_enqueue_one_winner_loser_trace_only(client):
    session_a = _login(client, "admin", "admin123")
    session_b = _login(client, "delegate", "delegate123")

    failures = []
    for i in range(6):
        pid = _passed_proposal(f"P-RACE-{int(time.time() * 1000)}-{i}")
        out = duel_enq_nolock(
            client, session_a, session_b, pid, f"TL-CA-{i}-{pid}", f"TL-CB-{i}-{pid}"
        )
        statuses = {code: st for code, (st, _b) in out.items()}
        winners = [c for c, (st, _b) in out.items() if st == 200]
        with dbmod.connect() as conn:
            active = conn.execute(
                "SELECT COUNT(*) FROM timelock_queue WHERE proposal_id=? AND status IN ('queued','ready')",
                (pid,),
            ).fetchone()[0]
        trail = _contention_trail(pid)
        if len(winners) != 1 or active != 1 or not trail:
            failures.append(
                {
                    "proposal_id": pid,
                    "statuses": statuses,
                    "active_rows": active,
                    "trail": trail,
                }
            )
    assert not failures, f"抢「{LOCK_NAME}」后非一胜一败 / 败方仍有正式行 / 无争用痕：{failures}"


def test_loser_trace_names_lock_key_and_both_sessions(client):
    session_a = _login(client, "admin", "admin123")
    session_b = _login(client, "delegate", "delegate123")
    pid = _passed_proposal(f"P-RACE-T-{int(time.time() * 1000)}")

    out = duel_enq_nolock(
        client, session_a, session_b, pid, f"TL-TA-{pid}", f"TL-TB-{pid}"
    )
    winners = [c for c, (st, _b) in out.items() if st == 200]
    losers = [c for c, (st, _b) in out.items() if st != 200]
    assert len(winners) == 1 and len(losers) == 1, out

    trail = _contention_trail(pid)
    assert trail, f"落败会话无争用痕（不可回看）：{trail}"
    blob = " ".join(f"{t['detail']} {t['actor']}" for t in trail)
    # 交班点名：锁键与两路会话号都在争用痕里
    assert LOCK_NAME in blob, f"争用痕未点名锁键「{LOCK_NAME}」：{blob}"
    for who in ("admin", "delegate"):
        assert who in blob, f"争用痕未点名会话「{who}」：{blob}"
    # 争用痕不得挂成功旗
    for t in trail:
        assert "success" not in t["detail"].lower(), f"争用痕挂了成功旗：{t}"
        assert "ok" not in t["detail"].lower(), f"争用痕挂了成功旗：{t}"

    # 败方零正式：正式行只属于赢家
    with dbmod.connect() as conn:
        queued = [
            r["code"]
            for r in conn.execute(
                "SELECT code FROM timelock_queue WHERE proposal_id=? AND status IN ('queued','ready')",
                (pid,),
            ).fetchall()
        ]
    assert queued == winners, f"落败方仍落正式：{queued} vs 赢家 {winners}"

"""失败测甲（同提案双行正式 queued 时锁）：

未修锁代码上必红：两路会话同时 enqueue 同一提案，两笔正式 queued 双成。

验收只看「同提案仅一正式时锁；落败零正式」。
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

DB = Path(tempfile.gettempdir()) / "voteseal_bug_enq_red.db"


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
    """起笔夹具：直接落一条 passed 提案，专供入队复现。"""
    with dbmod.connect() as conn:
        cur = conn.execute(
            "INSERT INTO proposals(code,council_id,snapshot_id,title,body,calldata_digest,status,author,created_at,note) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (code, 1, 1, "并发入队复现", "b", "cd_enq_red", "passed", "admin", time.time(), ""),
        )
        conn.commit()
        return cur.lastrowid


def _duel_enqueue(client, session_a, session_b, proposal_id, code_a, code_b):
    """同提案双 enqueue 并发起笔（fence 同时放行）。"""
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


def test_same_proposal_only_one_official_timelock(client):
    session_a = _login(client, "admin", "admin123")
    session_b = _login(client, "delegate", "delegate123")

    failures = []
    rounds = 6
    for i in range(rounds):
        pid = _passed_proposal(f"P-RED-{int(time.time() * 1000)}-{i}")
        out = _duel_enqueue(
            client, session_a, session_b, pid, f"TL-RA-{i}-{pid}", f"TL-RB-{i}-{pid}"
        )
        winners = [code for code, (status, _t) in out.items() if status == 200]
        with dbmod.connect() as conn:
            active = conn.execute(
                "SELECT COUNT(*) FROM timelock_queue WHERE proposal_id=? AND status IN ('queued','ready')",
                (pid,),
            ).fetchone()[0]
            prop_status = conn.execute(
                "SELECT status FROM proposals WHERE id=?", (pid,)
            ).fetchone()["status"]
        if len(winners) != 1 or active != 1:
            failures.append(
                {"proposal_id": pid, "statuses": {c: s for c, (s, _t) in out.items()}, "active_rows": active}
            )

    assert not failures, f"同提案并发入队出现正式双成（失败测甲）：{failures}"

    # 落败零正式：唯一那条正式行必须属于唯一成功方
    pid = failures_probe = _passed_proposal(f"P-RED-WIN-{int(time.time() * 1000)}")
    out = _duel_enqueue(client, session_a, session_b, pid, f"TL-WA-{pid}", f"TL-WB-{pid}")
    winner_codes = [c for c, (s, _t) in out.items() if s == 200]
    assert len(winner_codes) == 1, out
    with dbmod.connect() as conn:
        queued_codes = [
            r["code"]
            for r in conn.execute(
                "SELECT code FROM timelock_queue WHERE proposal_id=? AND status IN ('queued','ready')",
                (pid,),
            ).fetchall()
        ]
    assert queued_codes == winner_codes, f"落败方仍落了正式时锁：{queued_codes} vs 赢家 {winner_codes}"

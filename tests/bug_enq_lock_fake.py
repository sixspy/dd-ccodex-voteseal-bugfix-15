"""失败测乙（时锁页把双行当成单队列假绿）：

未修读侧代码上必红：库里同提案已有两条正式 active 时锁时，
时锁队列页 / 提案页必须把「双行」显式暴露为冲突，而不是折叠成一条健康队列（假绿）。

本测用直落两行模拟历史双成 / 绕过写路径的脏数据，验证读侧独立核销「队列唯一」。
验收只看双行是否被暴露。
"""
from __future__ import annotations

import os
import tempfile
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
os.environ.setdefault("PYTHONPATH", str(ROOT / "backend"))

import db as dbmod  # noqa: E402
from app import app  # noqa: E402

DB = Path(tempfile.gettempdir()) / "voteseal_bug_enq_fake.db"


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


def _seed_double_active(code_prefix):
    """起笔夹具：为同一 passed 提案直落两条正式 queued 行（模拟历史双成脏数据）。"""
    pid = None
    with dbmod.connect() as conn:
        cur = conn.execute(
            "INSERT INTO proposals(code,council_id,snapshot_id,title,body,calldata_digest,status,author,created_at,note) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                f"{code_prefix}-PROP",
                1,
                1,
                "双行假绿复现",
                "b",
                "cd_enq_fake",
                "queued",
                "admin",
                time.time(),
                "",
            ),
        )
        pid = cur.lastrowid
        now = time.time()
        for suffix in ("A", "B"):
            conn.execute(
                "INSERT INTO timelock_queue(code,proposal_id,council_id,status,eta_at,queued_at,note) "
                "VALUES(?,?,?,?,?,?,?)",
                (f"{code_prefix}-TL-{suffix}", pid, 1, "queued", now + 3600, now, ""),
            )
        conn.commit()
    return pid


def test_timelock_page_exposes_double_not_single_fake_green(client):
    headers = _login(client, "admin", "admin123")
    pid = _seed_double_active(f"FAKE-{int(time.time() * 1000)}")

    # 时锁队列页数据源：两行必须都在，且逐行带冲突旗（不是折叠成一条健康队列）
    rows = client.get("/api/timelock", headers=headers).json()
    mine = [
        r
        for r in rows
        if r.get("proposal_id") == pid and r.get("status") in ("queued", "ready")
    ]
    assert len(mine) == 2, f"时锁队列页把双行折叠成单队列（假绿）：{mine}"
    for r in mine:
        assert r.get("conflict") is True, f"时锁行未标冲突，双行被当成健康单队列：{r}"
        assert r.get("active_count") == 2, f"时锁行 active_count 未如实反映双行：{r}"


def test_proposal_page_exposes_timelock_conflict(client):
    headers = _login(client, "admin", "admin123")
    pid = _seed_double_active(f"FAKEP-{int(time.time() * 1000)}")

    # 提案页数据源（异服务落点）：提案详情必须显式报告时锁冲突
    detail = client.get(f"/api/proposals/{pid}", headers=headers).json()
    assert detail.get("timelock_active_count") == 2, f"提案详情未如实报告 active 时锁数：{detail}"
    assert detail.get("timelock_conflict") is True, f"提案页未暴露双行时锁冲突（假绿）：{detail}"

"""设备接入口定位服务。

轮询器按轮次上报每台交换机的完整 MAC 表；网管按 VLAN+MAC 查询设备
当前接在哪个交换机端口。互联口不算接入口。

上报落库由单线程换表队列串行处理（见 app.queue）：补报的多轮整表先
按交换机排队，轮到该机时只写队列里轮次最高的一份，减少"刚写完就被
覆盖"的无效换表；定位请求不经过队列，不受排队影响。
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query

from .db import Database, MacRecord
from .models import InterconnectIn, MacTableIn, normalize_mac
from .queue import QueueClosedError, TableQueueManager

DEFAULT_TTL_SECONDS = 900.0


def create_app(db_path: str | None = None, ttl: float | None = None) -> FastAPI:
    db_path = db_path or os.environ.get("DB_PATH", "locator.db")
    ttl = float(
        ttl
        if ttl is not None
        else os.environ.get("TABLE_TTL_SECONDS", str(DEFAULT_TTL_SECONDS))
    )
    db = Database(db_path)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # 已生效轮次从 SQLite 恢复，保证重启后旧轮次上报仍判 stale
        manager = TableQueueManager(db, db.effective_rounds())
        app.state.queue = manager
        try:
            yield
        finally:
            manager.close()
            db.close()

    app = FastAPI(title="设备接入口定位服务", version="1.1.0", lifespan=lifespan)
    app.state.db = db
    app.state.ttl = ttl

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    # ---------------- 轮询器：整表上报（排队串行换表） ----------------
    @app.put("/switches/{switch_id}/mac-table")
    def put_mac_table(switch_id: str, body: MacTableIn) -> dict:
        switch_id = switch_id.strip()
        if not switch_id:
            raise HTTPException(422, "switch_id 不能为空")
        entries = [MacRecord(e.vlan, e.mac, e.port) for e in body.entries]
        try:
            replaced, current_round = app.state.queue.submit(
                switch_id, body.round, body.collected_epoch(), entries
            )
        except QueueClosedError as exc:
            raise HTTPException(503, str(exc)) from exc
        except Exception as exc:
            # 本次写表失败：SQLite 事务已回滚，旧表继续供定位
            raise HTTPException(500, f"写表失败，旧表保留: {exc}") from exc
        return {
            "switch_id": switch_id,
            "replaced": replaced,
            "round": current_round,
            "entries": len(entries) if replaced else None,
            "reason": None if replaced else "stale_round",
        }

    @app.get("/switches")
    def list_switches() -> dict:
        return {"ttl_seconds": ttl, "switches": db.list_tables(ttl)}

    # ---------------- 网管：互联口清单整批替换 ----------------
    @app.put("/interconnect-ports")
    def put_interconnect(body: InterconnectIn) -> dict:
        ports = {(p.switch_id, p.port) for p in body.ports}
        version, effective_at = db.replace_interconnect(ports)
        return {
            "version": version,
            "effective_at": effective_at,
            "count": len(ports),
        }

    @app.get("/interconnect-ports")
    def get_interconnect() -> dict:
        return db.get_interconnect()

    # ---------------- 网管：按 VLAN+MAC 定位（不经队列，不等待排空） ----------------
    @app.get("/locate")
    def locate(
        vlan: int = Query(ge=1, le=4094),
        mac: str = Query(min_length=1),
    ) -> dict:
        try:
            mac_norm = normalize_mac(mac)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        now, candidates = db.locate(vlan, mac_norm, ttl)
        result = {
            "vlan": vlan,
            "mac": mac_norm,
            "evaluated_at": now,
            "status": "not_found",
            "access_port": None,
            "candidates": [],
        }
        if len(candidates) == 1:
            sw, port = candidates[0]
            result["status"] = "located"
            result["access_port"] = {"switch_id": sw, "port": port}
        elif len(candidates) > 1:
            result["status"] = "conflict"
            result["candidates"] = [
                {"switch_id": sw, "port": port} for sw, port in candidates
            ]
        return result

    return app


app = create_app()

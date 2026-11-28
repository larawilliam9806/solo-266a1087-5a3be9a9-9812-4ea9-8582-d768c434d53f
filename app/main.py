"""设备接入口定位服务。

轮询器按轮次上报每台交换机的完整 MAC 表；网管按 VLAN+MAC 查询设备
当前接在哪个交换机端口。互联口不算接入口。
"""

from __future__ import annotations

import os

from fastapi import FastAPI, HTTPException, Query

from .db import Database, MacRecord
from .models import InterconnectIn, MacTableIn, normalize_mac

DEFAULT_TTL_SECONDS = 900.0


def create_app(db_path: str | None = None, ttl: float | None = None) -> FastAPI:
    db_path = db_path or os.environ.get("DB_PATH", "locator.db")
    ttl = float(
        ttl
        if ttl is not None
        else os.environ.get("TABLE_TTL_SECONDS", str(DEFAULT_TTL_SECONDS))
    )
    db = Database(db_path)

    app = FastAPI(title="设备接入口定位服务", version="1.0.0")
    app.state.db = db
    app.state.ttl = ttl

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    # ---------------- 轮询器：整表上报 ----------------
    @app.put("/switches/{switch_id}/mac-table")
    def put_mac_table(switch_id: str, body: MacTableIn) -> dict:
        switch_id = switch_id.strip()
        if not switch_id:
            raise HTTPException(422, "switch_id 不能为空")
        entries = [MacRecord(e.vlan, e.mac, e.port) for e in body.entries]
        replaced, current_round = db.replace_table(
            switch_id, body.round, body.collected_epoch(), entries
        )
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

    # ---------------- 网管：按 VLAN+MAC 定位 ----------------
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

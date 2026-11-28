"""SQLite 存储层。

设计要点：
- 每台交换机只保留一份当前 MAC 表，更高轮次到来时在同一事务内整体换表；
  换表失败回滚，旧表原样保留，定位查询仍读到旧表。
- 整表换表由 app.queue.TableQueueManager 单线程串行调度（每台机只写其队列
  中轮次最高的一份），本层的轮次守卫保留为最后防线。
- 互联口清单整批替换，替换事务内记录"被移出清单的口"及其生效时刻，
  供定位时过滤移出前采集的旧记录。
- 所有读取都在同一把锁内完成，一次定位拿到的是同一时点已生效的
  表与互联关系快照；写入是短事务，读写互不死锁（WAL 模式）。
"""

from __future__ import annotations

import sqlite3
import threading
import time
from typing import Iterable, NamedTuple

SCHEMA = """
CREATE TABLE IF NOT EXISTS switch_tables (
    switch_id    TEXT PRIMARY KEY,
    round        INTEGER NOT NULL,
    collected_at REAL    NOT NULL,   -- 轮询器采集时刻（epoch 秒）
    received_at  REAL    NOT NULL    -- 服务收到时刻（epoch 秒）
);

CREATE TABLE IF NOT EXISTS mac_entries (
    switch_id TEXT    NOT NULL,
    vlan      INTEGER NOT NULL,
    mac       TEXT    NOT NULL,      -- 归一化为 aa:bb:cc:dd:ee:ff
    port      TEXT    NOT NULL,
    PRIMARY KEY (switch_id, vlan, mac, port)
);
CREATE INDEX IF NOT EXISTS idx_mac_entries_lookup ON mac_entries (vlan, mac);

-- 当前互联口清单的元信息（单行表）
CREATE TABLE IF NOT EXISTS interconnect_state (
    id           INTEGER PRIMARY KEY CHECK (id = 1),
    version      INTEGER NOT NULL,
    effective_at REAL    NOT NULL    -- 当前清单生效时刻（epoch 秒）
);

-- 当前生效的互联口清单
CREATE TABLE IF NOT EXISTS interconnect_ports (
    switch_id TEXT NOT NULL,
    port      TEXT NOT NULL,
    PRIMARY KEY (switch_id, port)
);

-- 曾被移出清单、且至今不在清单内的口：只有清单生效后采集的表才能让它们入选
CREATE TABLE IF NOT EXISTS removed_interconnect_ports (
    switch_id  TEXT NOT NULL,
    port       TEXT NOT NULL,
    removed_at REAL NOT NULL,        -- 最近一次把它移出清单的清单生效时刻
    PRIMARY KEY (switch_id, port)
);
"""


class MacRecord(NamedTuple):
    vlan: int
    mac: str
    port: str


class Database:
    def __init__(self, path: str) -> None:
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(SCHEMA)
        self._conn.execute(
            "INSERT OR IGNORE INTO interconnect_state (id, version, effective_at)"
            " VALUES (1, 0, 0.0)"
        )
        self._conn.commit()
        self._lock = threading.Lock()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------
    # 换表：只接受更高轮次；事务内整体替换，失败回滚保留旧表
    # ------------------------------------------------------------------
    def replace_table(
        self,
        switch_id: str,
        round_no: int,
        collected_at: float,
        entries: Iterable[MacRecord],
    ) -> tuple[bool, int | None]:
        """返回 (是否换表, 换表后该交换机当前轮次)。"""
        rows = [(switch_id, e.vlan, e.mac, e.port) for e in entries]
        with self._lock:
            row = self._conn.execute(
                "SELECT round FROM switch_tables WHERE switch_id = ?",
                (switch_id,),
            ).fetchone()
            current = row["round"] if row else None
            if current is not None and round_no <= current:
                return False, current
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                self._conn.execute(
                    "DELETE FROM mac_entries WHERE switch_id = ?", (switch_id,)
                )
                self._conn.executemany(
                    "INSERT OR IGNORE INTO mac_entries (switch_id, vlan, mac, port)"
                    " VALUES (?, ?, ?, ?)",
                    rows,
                )
                self._conn.execute(
                    "INSERT INTO switch_tables (switch_id, round, collected_at, received_at)"
                    " VALUES (?, ?, ?, ?)"
                    " ON CONFLICT(switch_id) DO UPDATE SET"
                    "   round = excluded.round,"
                    "   collected_at = excluded.collected_at,"
                    "   received_at = excluded.received_at",
                    (switch_id, round_no, collected_at, time.time()),
                )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
            return True, round_no

    def effective_rounds(self) -> dict[str, int]:
        """各交换机当前已生效轮次（队列管理器启动时据此初始化）。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT switch_id, round FROM switch_tables"
            ).fetchall()
        return {r["switch_id"]: r["round"] for r in rows}

    # ------------------------------------------------------------------
    # 互联口清单整批替换；失败回滚保留旧清单
    # ------------------------------------------------------------------
    def replace_interconnect(
        self, ports: Iterable[tuple[str, str]]
    ) -> tuple[int, float]:
        """返回 (新版本号, 生效时刻)。"""
        now = time.time()
        new = set(ports)
        with self._lock:
            old = {
                (r["switch_id"], r["port"])
                for r in self._conn.execute(
                    "SELECT switch_id, port FROM interconnect_ports"
                )
            }
            removed = old - new
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                self._conn.execute("DELETE FROM interconnect_ports")
                self._conn.executemany(
                    "INSERT INTO interconnect_ports (switch_id, port) VALUES (?, ?)",
                    sorted(new),
                )
                # 重新入清单的口不再是"被移出"状态
                self._conn.executemany(
                    "DELETE FROM removed_interconnect_ports"
                    " WHERE switch_id = ? AND port = ?",
                    sorted(new),
                )
                # 本次被移出的口：记录本次清单生效时刻；
                # 之前已移出且仍不在清单内的口保留原 removed_at
                self._conn.executemany(
                    "INSERT INTO removed_interconnect_ports (switch_id, port, removed_at)"
                    " VALUES (?, ?, ?)"
                    " ON CONFLICT(switch_id, port)"
                    " DO UPDATE SET removed_at = excluded.removed_at",
                    [(sw, p, now) for sw, p in sorted(removed)],
                )
                self._conn.execute(
                    "UPDATE interconnect_state"
                    " SET version = version + 1, effective_at = ? WHERE id = 1",
                    (now,),
                )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
            version = self._conn.execute(
                "SELECT version FROM interconnect_state WHERE id = 1"
            ).fetchone()["version"]
            return version, now

    # ------------------------------------------------------------------
    # 定位：同一时点快照，只看目标 VLAN+MAC 的学习记录
    # ------------------------------------------------------------------
    def locate(self, vlan: int, mac: str, ttl: float) -> tuple[float, list[tuple[str, str]]]:
        """返回 (判定时刻, 候选接入口列表[(switch_id, port), ...])。"""
        now = time.time()
        cutoff = now - ttl
        with self._lock:
            rows = self._conn.execute(
                "SELECT e.switch_id AS sw, e.port AS port, t.collected_at AS ca"
                " FROM mac_entries e"
                " JOIN switch_tables t ON t.switch_id = e.switch_id"
                " WHERE e.vlan = ? AND e.mac = ? AND t.collected_at >= ?",
                (vlan, mac, cutoff),
            ).fetchall()
            interconnect = {
                (r["switch_id"], r["port"])
                for r in self._conn.execute(
                    "SELECT switch_id, port FROM interconnect_ports"
                )
            }
            removed = {
                (r["switch_id"], r["port"]): r["removed_at"]
                for r in self._conn.execute(
                    "SELECT switch_id, port, removed_at FROM removed_interconnect_ports"
                )
            }
        candidates: set[tuple[str, str]] = set()
        for r in rows:
            key = (r["sw"], r["port"])
            if key in interconnect:
                continue  # 互联口不算接入口
            removed_at = removed.get(key)
            if removed_at is not None and r["ca"] < removed_at:
                continue  # 被移出清单的口：清单生效前采集的记录不算
            candidates.add(key)
        return now, sorted(candidates)

    # ------------------------------------------------------------------
    # 状态查询（运维辅助）
    # ------------------------------------------------------------------
    def list_tables(self, ttl: float) -> list[dict]:
        now = time.time()
        with self._lock:
            rows = self._conn.execute(
                "SELECT t.switch_id, t.round, t.collected_at, t.received_at,"
                "       COUNT(e.rowid) AS entries"
                " FROM switch_tables t"
                " LEFT JOIN mac_entries e ON e.switch_id = t.switch_id"
                " GROUP BY t.switch_id ORDER BY t.switch_id"
            ).fetchall()
        return [
            {
                "switch_id": r["switch_id"],
                "round": r["round"],
                "collected_at": r["collected_at"],
                "received_at": r["received_at"],
                "age_seconds": round(now - r["collected_at"], 3),
                "valid": now - r["collected_at"] <= ttl,
                "entries": r["entries"],
            }
            for r in rows
        ]

    def get_interconnect(self) -> dict:
        with self._lock:
            state = self._conn.execute(
                "SELECT version, effective_at FROM interconnect_state WHERE id = 1"
            ).fetchone()
            ports = self._conn.execute(
                "SELECT switch_id, port FROM interconnect_ports ORDER BY switch_id, port"
            ).fetchall()
            removed = self._conn.execute(
                "SELECT switch_id, port, removed_at FROM removed_interconnect_ports"
                " ORDER BY switch_id, port"
            ).fetchall()
        return {
            "version": state["version"],
            "effective_at": state["effective_at"],
            "ports": [{"switch_id": r["switch_id"], "port": r["port"]} for r in ports],
            "removed_ports": [
                {
                    "switch_id": r["switch_id"],
                    "port": r["port"],
                    "removed_at": r["removed_at"],
                }
                for r in removed
            ],
        }

"""HTTP 端到端：补报批量到达时的换表队列语义、定位不排队、写失败 500。"""

import threading
import time

import pytest
from fastapi.testclient import TestClient

from app.main import create_app

TTL = 300.0
MAC = "aa:bb:cc:dd:ee:ff"


@pytest.fixture()
def client(tmp_path):
    app = create_app(db_path=str(tmp_path / "http.db"), ttl=TTL)
    with TestClient(app) as c:
        yield c


def upload(client, switch, round_no, port, collected_at=None):
    ca = collected_at if collected_at is not None else time.time()
    return client.put(
        f"/switches/{switch}/mac-table",
        json={
            "round": round_no,
            "collected_at": ca,
            "entries": [{"vlan": 10, "mac": MAC, "port": port}],
        },
    )


def test_batch_backfill_writes_only_highest_round(client):
    """同一交换机补报多轮：并发到达时只生效最高轮，低轮返回 stale 且带生效轮次。"""
    results = {}

    def worker(rnd, port):
        results[rnd] = upload(client, "sw1", rnd, port).json()

    threads = [
        threading.Thread(target=worker, args=(r, f"Gi1/0/{r}"))
        for r in range(1, 6)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # 最高轮 5 一定换表成功；低轮若在高轮入队前已串行换表则 replaced=True，
    # 若被已生效轮次覆盖则 stale（reason 正确、带当时生效轮次、entries 为空）
    assert results[5]["replaced"] is True
    assert results[5]["round"] == 5
    for r in range(1, 5):
        body = results[r]
        if body["replaced"]:
            assert body["round"] == r  # 受理时换表成功，生效轮次即自身
        else:
            assert body["reason"] == "stale_round"
            assert body["entries"] is None
            assert body["round"] >= r  # stale 响应带当时已生效轮次
    sw = client.get("/switches").json()["switches"]
    assert len(sw) == 1 and sw[0]["round"] == 5
    # 最终定位看到的是轮 5 的端口
    body = client.get("/locate", params={"vlan": 10, "mac": MAC}).json()
    assert body["access_port"] == {"switch_id": "sw1", "port": "Gi1/0/5"}


def test_locate_does_not_wait_for_queue_drain(client, monkeypatch):
    """换表线程被挡在一次慢写入时，/locate 仍只等 DB 短事务锁，立即返回。"""
    app = client.app
    db = app.state.db
    gate = threading.Event()
    entered = threading.Event()
    original = db.replace_table

    def slow_replace(*args, **kwargs):
        entered.set()
        gate.wait(timeout=5)
        return original(*args, **kwargs)

    monkeypatch.setattr(db, "replace_table", slow_replace)

    # 触发一次会被阻塞的上报（后台线程）
    t = threading.Thread(
        target=lambda: upload(client, "sw1", 1, "Gi1/0/1")
    )
    t.start()
    assert entered.wait(timeout=5)

    # 换表尚未完成：定位不依赖队列排空，立刻返回 not_found
    start = time.time()
    body = client.get("/locate", params={"vlan": 10, "mac": MAC}).json()
    assert time.time() - start < 2
    assert body["status"] == "not_found"

    gate.set()
    t.join(timeout=5)
    # 换表完成后定位可见
    body = client.get("/locate", params={"vlan": 10, "mac": MAC}).json()
    assert body["status"] == "located"


def test_write_failure_returns_500_but_old_table_still_locates(client, monkeypatch):
    upload(client, "sw1", 1, "Gi1/0/1").raise_for_status()

    def boom(*args, **kwargs):
        raise RuntimeError("simulated disk failure")

    monkeypatch.setattr(client.app.state.db, "replace_table", boom)
    r = upload(client, "sw1", 2, "Gi1/0/2")
    assert r.status_code == 500

    # 旧表继续供定位，轮次未前进
    body = client.get("/locate", params={"vlan": 10, "mac": MAC}).json()
    assert body["access_port"]["port"] == "Gi1/0/1"
    assert client.get("/switches").json()["switches"][0]["round"] == 1


def test_round_robin_across_two_switches(client):
    """两台机交替上报：每次尝试结束后另一台先获得机会，最终各自生效最高轮。"""
    results = {}

    def worker(switch, rnd):
        results[(switch, rnd)] = upload(
            client, switch, rnd, f"{switch}-p{rnd}"
        ).json()

    threads = []
    for r in range(1, 4):
        threads.append(threading.Thread(target=worker, args=("swA", r)))
        threads.append(threading.Thread(target=worker, args=("swB", r)))
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    tables = {s["switch_id"]: s["round"] for s in client.get("/switches").json()["switches"]}
    assert tables == {"swA": 3, "swB": 3}
    # 所有响应的 round 字段都不小于自己请求的轮次
    for (sw, rnd), body in results.items():
        assert body["round"] >= rnd


def test_stale_response_carries_effective_round(client):
    upload(client, "sw1", 10, "Gi1/0/1").raise_for_status()
    r = upload(client, "sw1", 7, "Gi1/0/9")
    body = r.json()
    assert body["replaced"] is False
    assert body["reason"] == "stale_round"
    assert body["round"] == 10  # 带当时已生效轮次

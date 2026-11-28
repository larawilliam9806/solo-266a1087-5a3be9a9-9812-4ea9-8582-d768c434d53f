import time

import pytest
from fastapi.testclient import TestClient

from app.main import create_app

TTL = 300.0
MAC = "aa:bb:cc:dd:ee:ff"


@pytest.fixture()
def client(tmp_path):
    app = create_app(db_path=str(tmp_path / "test.db"), ttl=TTL)
    with TestClient(app) as c:
        yield c


def upload(client, switch, round_no, entries, collected_at=None):
    ca = collected_at if collected_at is not None else time.time()
    return client.put(
        f"/switches/{switch}/mac-table",
        json={"round": round_no, "collected_at": ca, "entries": entries},
    )


def locate(client, vlan=10, mac=MAC):
    return client.get("/locate", params={"vlan": vlan, "mac": mac})


def set_interconnect(client, ports):
    return client.put("/interconnect-ports", json={"ports": ports})


# ---------------------------------------------------------------- 基本定位

def test_locate_unique_access_port(client):
    r = upload(client, "sw1", 1, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/1"}])
    assert r.status_code == 200 and r.json()["replaced"] is True

    body = locate(client).json()
    assert body["status"] == "located"
    assert body["access_port"] == {"switch_id": "sw1", "port": "Gi1/0/1"}


def test_not_found(client):
    assert locate(client).json()["status"] == "not_found"


def test_query_only_reads_target_vlan_and_mac(client):
    upload(client, "sw1", 1, [{"vlan": 20, "mac": MAC, "port": "Gi1/0/1"}])
    upload(client, "sw2", 1, [{"vlan": 10, "mac": "00:11:22:33:44:55", "port": "Gi1/0/9"}])
    # VLAN 20 的记录不影响 VLAN 10 的查询；别的 MAC 也不影响
    assert locate(client, vlan=10).json()["status"] == "not_found"
    assert locate(client, vlan=20).json()["status"] == "located"


def test_conflict_returns_all_ports(client):
    upload(client, "sw1", 1, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/1"}])
    upload(client, "sw2", 1, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/2"}])
    upload(client, "sw3", 1, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/3"}])

    body = locate(client).json()
    assert body["status"] == "conflict"
    assert body["access_port"] is None
    assert body["candidates"] == [
        {"switch_id": "sw1", "port": "Gi1/0/1"},
        {"switch_id": "sw2", "port": "Gi1/0/2"},
        {"switch_id": "sw3", "port": "Gi1/0/3"},
    ]


def test_mac_format_normalized(client):
    upload(client, "sw1", 1, [{"vlan": 10, "mac": "AABB.CCDD.EEFF", "port": "Gi1/0/1"}])
    assert locate(client, mac="aa-bb-cc-dd-ee-ff").json()["status"] == "located"
    assert locate(client, mac="aabbccddeeff").json()["status"] == "located"


# ---------------------------------------------------------------- 轮次换表

def test_only_higher_round_replaces(client):
    upload(client, "sw1", 5, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/1"}])

    r = upload(client, "sw1", 5, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/2"}])
    assert r.json()["replaced"] is False and r.json()["round"] == 5
    assert locate(client).json()["access_port"]["port"] == "Gi1/0/1"

    r = upload(client, "sw1", 4, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/3"}])
    assert r.json()["replaced"] is False
    assert locate(client).json()["access_port"]["port"] == "Gi1/0/1"

    r = upload(client, "sw1", 6, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/2"}])
    assert r.json()["replaced"] is True
    assert locate(client).json()["access_port"]["port"] == "Gi1/0/2"


def test_new_table_fully_replaces_old(client):
    upload(client, "sw1", 1, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/1"}])
    # 新一轮完整表里没有该 MAC：整表替换后应查不到
    upload(client, "sw1", 2, [{"vlan": 10, "mac": "00:11:22:33:44:55", "port": "Gi1/0/1"}])
    assert locate(client).json()["status"] == "not_found"


# ---------------------------------------------------------------- 有效期

def test_expired_table_not_used(client):
    upload(
        client, "sw1", 1,
        [{"vlan": 10, "mac": MAC, "port": "Gi1/0/1"}],
        collected_at=time.time() - TTL - 1,
    )
    assert locate(client).json()["status"] == "not_found"


def test_fresh_table_within_ttl_used(client):
    upload(
        client, "sw1", 1,
        [{"vlan": 10, "mac": MAC, "port": "Gi1/0/1"}],
        collected_at=time.time() - TTL + 30,
    )
    assert locate(client).json()["status"] == "located"


# ---------------------------------------------------------------- 互联口

def test_interconnect_port_not_access_port(client):
    # MAC 在 sw1 的互联口和 sw2 的接入口上同时可见
    upload(client, "sw1", 1, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/48"}])
    upload(client, "sw2", 1, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/7"}])
    r = set_interconnect(client, [{"switch_id": "sw1", "port": "Gi1/0/48"}])
    assert r.status_code == 200 and r.json()["count"] == 1

    body = locate(client).json()
    assert body["status"] == "located"
    assert body["access_port"] == {"switch_id": "sw2", "port": "Gi1/0/7"}


def test_all_candidates_interconnect_means_not_found(client):
    upload(client, "sw1", 1, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/48"}])
    set_interconnect(client, [{"switch_id": "sw1", "port": "Gi1/0/48"}])
    assert locate(client).json()["status"] == "not_found"


def test_list_replace_is_whole_batch(client):
    set_interconnect(client, [
        {"switch_id": "sw1", "port": "Gi1/0/48"},
        {"switch_id": "sw2", "port": "Gi1/0/48"},
    ])
    r = set_interconnect(client, [{"switch_id": "sw2", "port": "Gi1/0/48"}])
    assert r.json()["count"] == 1
    ports = client.get("/interconnect-ports").json()["ports"]
    assert ports == [{"switch_id": "sw2", "port": "Gi1/0/48"}]


def test_removed_port_needs_table_collected_after_list_effective(client):
    """移出清单的口：清单生效前采集的表不能让它入选，生效后采集的才行；
    其余口（从未在清单里）仍用有效期内的旧记录。"""
    t_old = time.time() - 60  # 旧表采集时刻（在 TTL 内）

    # 清单 v1：sw1:Gi0/1 是互联口
    set_interconnect(client, [{"switch_id": "sw1", "port": "Gi0/1"}])
    upload(client, "sw1", 1, [{"vlan": 10, "mac": MAC, "port": "Gi0/1"}], collected_at=t_old)
    upload(client, "sw2", 1, [{"vlan": 10, "mac": MAC, "port": "Gi0/2"}], collected_at=t_old)

    # v1 生效期间：互联口排除，唯一定位到 sw2
    body = locate(client).json()
    assert body["status"] == "located"
    assert body["access_port"] == {"switch_id": "sw2", "port": "Gi0/2"}

    # 清单 v2：整批替换为空，sw1:Gi0/1 被移出清单
    set_interconnect(client, [])

    # sw1:Gi0/1 的旧记录采集于 v2 生效前，仍不能入选；sw2 的旧记录仍有效
    body = locate(client).json()
    assert body["status"] == "located"
    assert body["access_port"] == {"switch_id": "sw2", "port": "Gi0/2"}

    # sw1 上报清单生效后采集的新表（更高轮次），Gi0/1 可以入选 → 冲突
    upload(client, "sw1", 2, [{"vlan": 10, "mac": MAC, "port": "Gi0/1"}])
    body = locate(client).json()
    assert body["status"] == "conflict"
    assert body["candidates"] == [
        {"switch_id": "sw1", "port": "Gi0/1"},
        {"switch_id": "sw2", "port": "Gi0/2"},
    ]


def test_readded_port_is_interconnect_again(client):
    upload(client, "sw1", 1, [{"vlan": 10, "mac": MAC, "port": "Gi0/1"}])
    set_interconnect(client, [{"switch_id": "sw1", "port": "Gi0/1"}])
    set_interconnect(client, [])  # 移出
    upload(client, "sw1", 2, [{"vlan": 10, "mac": MAC, "port": "Gi0/1"}])
    assert locate(client).json()["status"] == "located"  # 新表生效后可入选
    set_interconnect(client, [{"switch_id": "sw1", "port": "Gi0/1"}])  # 重新加入
    assert locate(client).json()["status"] == "not_found"  # 又是互联口


# ---------------------------------------------------------------- 失败沿用原状态

def test_failed_table_upload_keeps_old_state(client):
    upload(client, "sw1", 1, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/1"}])
    # 非法 MAC → 422，旧表不动
    r = upload(client, "sw1", 2, [{"vlan": 10, "mac": "zz:zz", "port": "Gi1/0/9"}])
    assert r.status_code == 422
    body = locate(client).json()
    assert body["status"] == "located"
    assert body["access_port"]["port"] == "Gi1/0/1"
    # 轮次也未前进
    assert client.get("/switches").json()["switches"][0]["round"] == 1


def test_failed_list_replace_keeps_old_state(client):
    set_interconnect(client, [{"switch_id": "sw1", "port": "Gi0/1"}])
    before = client.get("/interconnect-ports").json()
    r = client.put("/interconnect-ports", json={"ports": [{"switch_id": "", "port": "x"}]})
    assert r.status_code == 422
    after = client.get("/interconnect-ports").json()
    assert after == before


def test_queries_work_around_table_swaps(client):
    """换表期间查询照常：换表是原子事务，查询要么看到旧表要么看到新表。"""
    upload(client, "sw1", 1, [{"vlan": 10, "mac": MAC, "port": "Gi1/0/1"}])
    for i in range(2, 20):
        upload(client, "sw1", i, [{"vlan": 10, "mac": MAC, "port": f"Gi1/0/{i}"}])
        body = locate(client).json()
        assert body["status"] == "located"
        assert body["access_port"]["port"] == f"Gi1/0/{i}"

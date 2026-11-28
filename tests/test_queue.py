"""换表队列的行为测试。

覆盖需求：
- 轮到一台交换机时只写其队列里轮次最高的一份，同轮按受理先后；
- 等候上报只有被已生效轮次覆盖才返回 stale_round，且带当时生效轮次；
- 写表失败只让本次请求报错，旧表保留、其余上报继续排队；
- 多台交换机排队时按交换机轮转，已在等的其他机先获得换表机会；
- 关闭时排队请求快速失败；重启后从 SQLite 恢复生效轮次。
"""

import threading
import time

import pytest

from app.db import Database, MacRecord
from app.queue import QueueClosedError, TableQueueManager


class Gate:
    """把 worker 挡在一次写入尝试之前：release 前所有尝试都在等待。"""

    def __init__(self, open_initially: bool = False) -> None:
        self._open = threading.Event()
        if open_initially:
            self._open.set()
        self.attempts = 0
        self._lock = threading.Lock()

    def __call__(self) -> None:
        with self._lock:
            self.attempts += 1
        self._open.wait()

    def release(self) -> None:
        self._open.set()

    def arm(self) -> None:
        self._open.clear()


class FakeDB:
    """记录 replace_table 调用；可让指定 (交换机, 轮次) 的写入失败一次。"""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.rounds: dict[str, int] = {}
        self.calls: list[tuple[str, int]] = []
        self.fail_once: set[tuple[str, int]] = set()

    def replace_table(self, switch_id, round_no, collected_at, entries):
        with self.lock:
            current = self.rounds.get(switch_id)
            if current is not None and round_no <= current:
                return False, current
            self.calls.append((switch_id, round_no))
            if (switch_id, round_no) in self.fail_once:
                self.fail_once.remove((switch_id, round_no))
                raise RuntimeError("disk full")
            self.rounds[switch_id] = round_no
            return True, round_no


def entry(port="p1"):
    return [MacRecord(10, "aa:bb:cc:dd:ee:ff", port)]


def submit(manager, switch, round_no, port=None):
    return manager.submit(switch, round_no, 1000.0, entry(port or f"p-{round_no}"))


def wait_until(predicate, timeout=5.0):
    deadline = time.time() + timeout
    while not predicate():
        assert time.time() < deadline, "等待队列状态超时"
        time.sleep(0.005)


def submit_thread(manager, results, index, switch, round_no, port=None):
    def work():
        try:
            results[index] = submit(manager, switch, round_no, port)
        except Exception as exc:  # 失败结果也要回传给断言
            results[index] = exc

    t = threading.Thread(target=work)
    t.start()
    return t


@pytest.fixture()
def managers():
    """跟踪测试中创建的所有管理器，断言失败时也能可靠关闭 worker 线程。"""
    created: list[TableQueueManager] = []

    def make(db=None, **kwargs):
        mgr = TableQueueManager(db or FakeDB(), {}, **kwargs)
        created.append(mgr)
        return mgr

    yield make
    for mgr in created:
        mgr.close()


@pytest.fixture()
def manager(managers):
    return managers()


# ---------------------------------------------------------- 轮次选择


def test_only_highest_round_of_switch_is_written(managers):
    """补报 1..5 轮且都在排队时，只有轮次 5 落库；1..4 全部 stale。"""
    gate = Gate()
    db = FakeDB()
    mgr = managers(db, gate=gate)
    results: dict[int, tuple] = {}
    threads = [submit_thread(mgr, results, r, "sw1", r) for r in range(1, 6)]
    # worker 取到 sw1 后停在 gate；等它到达且 5 份全部入队后再放行
    wait_until(lambda: gate.attempts >= 1)
    wait_until(lambda: sum(mgr.pending_summary().values()) == 5)
    gate.release()
    for t in threads:
        t.join()

    assert db.calls == [("sw1", 5)]
    assert results[5] == (True, 5)
    for r in range(1, 5):
        assert results[r] == (False, 5)  # stale 且带当时生效轮次
    assert db.rounds == {"sw1": 5}
    assert mgr.pending_summary() == {}


def test_same_round_fifo_first_accepted_rest_stale(managers):
    """同轮次按受理先后：第一份换表，后到的同轮份 stale。"""
    gate = Gate()
    db = FakeDB()
    mgr = managers(db, gate=gate)
    results = {}
    t1 = submit_thread(mgr, results, 1, "sw1", 3, "first")
    t2 = submit_thread(mgr, results, 2, "sw1", 3, "second")
    wait_until(lambda: gate.attempts >= 1)
    wait_until(lambda: sum(mgr.pending_summary().values()) == 2)
    gate.release()
    t1.join()
    t2.join()

    assert db.calls == [("sw1", 3)]
    assert results[1] == (True, 3)
    assert results[2] == (False, 3)


def test_stale_submitted_after_effective_round_rejected_immediately(manager):
    """轮次不高于已生效轮次的上报不进队列，直接 stale。"""
    assert submit(manager, "sw1", 5) == (True, 5)
    assert submit(manager, "sw1", 5) == (False, 5)
    assert submit(manager, "sw1", 4) == (False, 5)
    assert manager._db.calls == [("sw1", 5)]
    assert manager.pending_summary() == {}


def test_higher_round_waits_through_lower_round_then_replaces(manager):
    """串行受理时每份各换一次表，高轮次依次生效，不会跳过中间轮。"""
    assert submit(manager, "sw1", 1) == (True, 1)
    assert submit(manager, "sw1", 2) == (True, 2)
    assert submit(manager, "sw1", 3) == (True, 3)
    assert manager._db.rounds["sw1"] == 3
    assert manager._db.calls == [("sw1", 1), ("sw1", 2), ("sw1", 3)]


def test_newly_arrived_higher_round_while_queued_replaces_lower(managers):
    """排队期间到来的更高轮次不提前作废低轮：到换表时刻统一取最高轮。"""
    gate = Gate()
    db = FakeDB()
    mgr = managers(db, gate=gate)
    results = {}
    t1 = submit_thread(mgr, results, 1, "sw1", 1)
    wait_until(lambda: gate.attempts >= 1)
    # worker 已停在 gate，轮 2、3 随后才入队
    t2 = submit_thread(mgr, results, 2, "sw1", 2)
    t3 = submit_thread(mgr, results, 3, "sw1", 3)
    wait_until(lambda: sum(mgr.pending_summary().values()) == 3)
    gate.release()
    for t in (t1, t2, t3):
        t.join()

    # 换表时刻只写最高轮 3；轮 1、2 被已生效轮 3 覆盖为 stale
    assert db.calls == [("sw1", 3)]
    assert results[3] == (True, 3)
    assert results[1] == (False, 3)
    assert results[2] == (False, 3)


# ---------------------------------------------------------- 写表失败


def test_failed_write_removed_but_higher_round_keeps_queued(managers):
    """轮 2 写入失败：只该请求报错、旧表保留；同机更高轮 3 不受影响，继续换表。"""
    db = FakeDB()
    db.fail_once.add(("sw1", 2))  # 轮 2 的写入失败一次
    gate = Gate(open_initially=True)
    mgr = managers(db, gate=gate)

    # 轮 1 先正常生效
    assert submit(mgr, "sw1", 1) == (True, 1)

    # 武装闸门：让轮 2 单独成为在途写入（此时轮 3 还未入队）
    gate.arm()
    results = {}
    t2 = submit_thread(mgr, results, 2, "sw1", 2)
    wait_until(lambda: gate.attempts >= 2)
    gate.release()
    t2.join(timeout=5)
    assert isinstance(results[2], RuntimeError)
    assert db.rounds == {"sw1": 1}  # 旧表保留、生效轮次不动

    # 轮 3 在失败之后才入队，正常换表；失败的轮 2 已移出队列、不重试
    t3 = submit_thread(mgr, results, 3, "sw1", 3)
    t3.join(timeout=5)
    assert results[3] == (True, 3)
    assert db.rounds == {"sw1": 3}
    assert db.calls == [("sw1", 1), ("sw1", 2), ("sw1", 3)]
    assert mgr.pending_summary() == {}


def test_lower_round_covered_before_its_turn_goes_stale_without_write(managers):
    """排队中的低轮在轮到它之前已被更高生效轮覆盖：直接 stale，不再发起写入。"""
    db = FakeDB()
    db.fail_once.add(("sw1", 2))  # 若轮 2 真的写库就会失败，用来反证它没被写
    gate = Gate()
    mgr = managers(db, gate=gate)

    results = {}
    t2 = submit_thread(mgr, results, 2, "sw1", 2)
    t3 = submit_thread(mgr, results, 3, "sw1", 3)
    wait_until(lambda: gate.attempts >= 1)
    wait_until(lambda: sum(mgr.pending_summary().values()) == 2)
    gate.release()
    t2.join(timeout=5)
    t3.join(timeout=5)

    # 只写最高轮 3；轮 2 被生效轮 3 覆盖为 stale，失败注入从未被消费
    assert db.calls == [("sw1", 3)]
    assert results[3] == (True, 3)
    assert results[2] == (False, 3)
    assert ("sw1", 2) in db.fail_once
    assert mgr.pending_summary() == {}


def test_write_failure_keeps_old_effective_round_for_later_stale_check(managers):
    db = FakeDB()
    db.fail_once.add(("sw1", 3))
    mgr = managers(db)

    assert submit(mgr, "sw1", 2) == (True, 2)
    with pytest.raises(RuntimeError):
        submit(mgr, "sw1", 3)
    # 生效轮次仍是 2：轮 2 的重复上报依旧 stale
    assert submit(mgr, "sw1", 2) == (False, 2)
    assert db.rounds == {"sw1": 2}


# ---------------------------------------------------------- 交换机级轮转


def test_round_robin_across_switches_each_one_attempt_per_turn(managers):
    gate = Gate()
    db = FakeDB()
    mgr = managers(db, gate=gate)
    results = {}
    threads = []
    # sw1: 轮1/2/3，sw2: 轮1/2，sw3: 轮1，全部排队后再放行
    threads += [submit_thread(mgr, results, ("sw1", r), "sw1", r) for r in (1, 2, 3)]
    threads += [submit_thread(mgr, results, ("sw2", r), "sw2", r) for r in (1, 2)]
    threads += [submit_thread(mgr, results, ("sw3", 1), "sw3", 1)]
    wait_until(lambda: gate.attempts >= 1)
    wait_until(lambda: set(mgr.pending_summary()) == {"sw1", "sw2", "sw3"})
    gate.release()
    for t in threads:
        t.join()

    # 第一轮每台机只尝试一次，且每台都写各自的最高轮次
    first_three = db.calls[:3]
    assert sorted(sw for sw, _ in first_three) == ["sw1", "sw2", "sw3"]
    assert ("sw1", 3) in first_three
    assert ("sw2", 2) in first_three
    assert ("sw3", 1) in first_three
    # 首轮结束后剩下 sw1 轮1/2、sw2 轮1 都被生效轮次覆盖为 stale，不再写库
    assert db.rounds == {"sw1": 3, "sw2": 2, "sw3": 1}
    assert results[("sw1", 3)] == (True, 3)
    assert results[("sw1", 1)] == (False, 3)
    assert results[("sw2", 1)] == (False, 2)


def test_waiting_switch_gets_turn_before_requeue_of_current_switch(managers):
    """轮到 sw1 时其队列里已有轮 1/2，只写最高轮 2（轮 1 被覆盖为 stale）；
    本次尝试结束后，等候中的 sw2 先获得换表机会，sw1 不霸占写入线程。"""
    gate = Gate()
    db = FakeDB()
    mgr = managers(db, gate=gate)

    first = {}
    t1 = submit_thread(mgr, first, 1, "sw1", 1)  # worker 取到 sw1，停在 gate
    wait_until(lambda: gate.attempts >= 1)

    # 此刻 sw1 正在尝试（不在 _order 中），新上报 sw1 轮2 与 sw2 轮1 入队
    later = {}
    t1b = submit_thread(mgr, later, 2, "sw1", 2)
    t2 = submit_thread(mgr, later, 3, "sw2", 1)
    wait_until(lambda: set(mgr.pending_summary()) == {"sw1", "sw2"})

    gate.release()
    t1.join()
    t1b.join()
    t2.join()

    # sw1 只写最高轮 2；之后 sw2（已在等）先换，sw1 无需再尝试
    assert db.calls == [("sw1", 2), ("sw2", 1)]
    # 轮 1 被已生效的轮 2 覆盖 → stale 且带生效轮次
    assert first[1] == (False, 2)
    assert later[2] == (True, 2)
    assert later[3] == (True, 1)


# ---------------------------------------------------------- 关闭与重启恢复


def test_close_fails_pending_requests(managers):
    # worker 停在挑选之前时，轮 2 确定还在排队；此时关闭必须立即 drain
    gate = Gate(open_initially=True)
    db = FakeDB()
    mgr = managers(db, gate=gate)
    assert submit(mgr, "sw1", 1) == (True, 1)

    gate.arm()
    result = {}
    t2 = submit_thread(mgr, result, 2, "sw1", 2)
    wait_until(lambda: gate.attempts >= 2)          # worker 已停在挑选前
    wait_until(lambda: sum(mgr.pending_summary().values()) == 1)

    # 关闭：排队中的轮 2 立即失败，close 不依赖 worker 唤醒
    closer = threading.Thread(target=mgr.close)
    closer.start()
    t2.join(timeout=5)
    closer.join(timeout=5)

    assert isinstance(result[2], QueueClosedError)
    assert not t2.is_alive() and not closer.is_alive()
    assert mgr.pending_summary() == {}
    # 轮 2 从未写库，旧表（轮 1）保留
    assert db.rounds == {"sw1": 1}


def test_closed_manager_rejects_new_submit(managers):
    mgr = managers()
    mgr.close()
    with pytest.raises(QueueClosedError):
        submit(mgr, "sw1", 1)


def test_effective_rounds_restored_from_db_on_startup(tmp_path, managers):
    db = Database(str(tmp_path / "restart.db"))
    db.replace_table("sw1", 7, 1000.0, entry())
    db.replace_table("sw2", 3, 1000.0, entry())

    mgr = managers(db)
    # 重启后旧轮次（含等于）直接 stale，不写库
    assert submit(mgr, "sw1", 7) == (False, 7)
    assert submit(mgr, "sw1", 6) == (False, 7)
    assert submit(mgr, "sw2", 3) == (False, 3)
    # 更高轮次正常换表
    assert submit(mgr, "sw1", 8) == (True, 8)
    db.close()

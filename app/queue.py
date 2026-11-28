"""单进程串行换表队列。

背景：轮询器重连服务时，可能把同一交换机积压的几轮完整 MAC 表一起
补报。若每份补报都立即换一次表，会出现"刚写完就被覆盖"的浪费。
本模块把所有上报交给单一线程串行落库，并保证：

- 每台交换机各自排队；轮到它换表时，只写该机队列里**轮次最高**的一份，
  同轮次按受理先后（FIFO）取第一份；
- 等候中的上报只有在其轮次被**已生效**轮次覆盖后才判定 stale_round，
  响应里带上当时生效的轮次；轮次高于当前生效轮次的上报会一直排队
  等待换表，不会因为排队期间来了更高轮次就提前作废；
- 写表失败只让本次写入的请求报错，旧表由 SQLite 事务原样保留供定位，
  该机尚未被覆盖的上报继续排队换表（失败的那一份移出队列、不重试）；
- 多台交换机都在排队时，每次写入尝试结束后把该机转到队尾，已经在等的
  其他交换机先获得换表机会（交换机级轮转，避免一台机霸占写入线程）；
- 定位接口不经过本队列，只需等待数据库的短事务锁，无需等待队列排空。
"""

from __future__ import annotations

import itertools
import threading
from dataclasses import dataclass, field
from typing import Callable, Iterable

from .db import MacRecord


class QueueClosedError(RuntimeError):
    """服务关闭过程中不再受理新的上报。"""


@dataclass
class _Item:
    """一份在排队等待换表的整表上报。"""

    seq: int
    switch_id: str
    round_no: int
    collected_at: float
    entries: list[MacRecord]
    done: threading.Event = field(default_factory=threading.Event)
    ok: bool = False
    # 换表成功后该交换机生效的轮次；stale 时为当时已生效的轮次
    effective_round: int | None = None
    error: Exception | None = None


class TableQueueManager:
    """串行化所有交换机的整表换表，落库仍复用 Database.replace_table。"""

    def __init__(
        self,
        db,
        effective_rounds: dict[str, int],
        gate: Callable[[], None] | None = None,
    ) -> None:
        self._db = db
        # 各交换机已生效轮次：启动时从 SQLite 读出，之后只在本管理器更新
        self._effective_rounds = dict(effective_rounds)
        # 测试钩子：每次写入尝试前调用，可用来把 worker 挡在一次尝试上
        self._gate = gate

        self._cv = threading.Condition(threading.Lock())
        self._pending: dict[str, list[_Item]] = {}
        # 待处理交换机的轮转顺序；不变式：队列非空的交换机必在此列表中
        self._order: list[str] = []
        self._seq = itertools.count()
        self._closed = False
        self._worker = threading.Thread(
            target=self._run, name="mac-table-writer", daemon=True
        )
        self._worker.start()

    # ------------------------------------------------------------------
    # 轮询器侧：受理一份上报并等待处理结果
    # ------------------------------------------------------------------
    def submit(
        self,
        switch_id: str,
        round_no: int,
        collected_at: float,
        entries: Iterable[MacRecord],
    ) -> tuple[bool, int | None]:
        """阻塞到该上报被处理，返回 (是否换表, 当时生效轮次)。

        上报轮次不高于当前已生效轮次时直接判 stale，不进入排队。
        """
        with self._cv:
            if self._closed:
                raise QueueClosedError("服务正在关闭，上报队列已停止受理")
            current = self._effective_rounds.get(switch_id)
            if current is not None and round_no <= current:
                # 已被生效轮次覆盖：直接 stale，无需排队
                return False, current
            item = _Item(
                seq=next(self._seq),
                switch_id=switch_id,
                round_no=round_no,
                collected_at=collected_at,
                entries=list(entries),
            )
            bucket = self._pending.setdefault(switch_id, [])
            bucket.append(item)
            if switch_id not in self._order:
                # 正在换表的那台机不在 _order 里；它若还有存量，由 worker
                # 在本次尝试结束后自行转到队尾，保证等候中的其他机先上
                self._order.append(switch_id)
            self._cv.notify()

            # 必须在锁内等待：worker 写表成功后于同一把锁内更新生效轮次，
            # 唤醒后本线程在锁内重读状态，避免跨线程读到过期的生效轮次
            while not item.done.is_set():
                self._cv.wait()
            if item.error is not None:
                raise item.error
            return item.ok, item.effective_round

    # ------------------------------------------------------------------
    # 写入线程：交换机级轮转，每台机一次尝试只写轮次最高的一份
    # ------------------------------------------------------------------
    def _run(self) -> None:
        while True:
            with self._cv:
                while not self._order and not self._closed:
                    self._cv.wait()
                if self._closed:
                    self._drain_on_close()
                    return
                switch_id = self._order.pop(0)

            # 写入前一刻才从该机队列挑选，保证拿到的是"轮到换表时"
            # 队列里轮次最高的一份（同轮次按受理先后）；gate 测试钩子
            # 也在挑选之前等待，确保所有补报都已入队
            if self._gate is not None:
                self._gate()

            with self._cv:
                if self._closed:
                    # 关闭期间被唤醒：不再发起新写入，排队项统一快速失败
                    self._drain_on_close()
                    return
                bucket = self._pending.get(switch_id)
                if not bucket:
                    # 关闭 drain 等竞态下队列可能已不存在：跳过本轮
                    continue
                item = max(bucket, key=lambda it: (it.round_no, -it.seq))

            self._attempt(switch_id, item)

    def _attempt(self, switch_id: str, item: _Item) -> None:
        # DB 短事务在锁外执行，避免写入期间阻塞其他机入队和定位读取
        write_error: Exception | None = None
        replaced = False
        current_round: int | None = None
        try:
            replaced, current_round = self._db.replace_table(
                switch_id, item.round_no, item.collected_at, item.entries
            )
        except Exception as exc:  # 写表失败：只让本请求报错，旧表保留
            write_error = exc

        with self._cv:
            bucket = self._pending.get(switch_id, [])
            if write_error is not None:
                # 仅本次写入的请求报错；生效轮次不动，其他上报继续排队
                if item in bucket:
                    bucket.remove(item)
                self._finish_item(
                    item, ok=False, effective_round=None, error=write_error
                )
            elif replaced:
                # 新轮次已生效：写入项本身成功；该机其余被生效轮次覆盖的
                # 等候上报一并判 stale（响应带当时生效轮次）
                self._effective_rounds[switch_id] = current_round
                for other in bucket[:]:
                    if other is item:
                        self._finish_item(
                            other,
                            ok=True,
                            effective_round=current_round,
                            error=None,
                        )
                        bucket.remove(other)
                    elif other.round_no <= current_round:
                        self._finish_item(
                            other,
                            ok=False,
                            effective_round=current_round,
                            error=None,
                        )
                        bucket.remove(other)
            else:
                # 兜底：DB 侧轮次守卫拒绝（正常路径在 submit 时已拦住）
                if item in bucket:
                    bucket.remove(item)
                self._finish_item(
                    item, ok=False, effective_round=current_round, error=None
                )
                current = self._effective_rounds.get(switch_id)
                if current is not None:
                    for other in bucket[:]:
                        if other.round_no <= current:
                            self._finish_item(
                                other, ok=False, effective_round=current, error=None
                            )
                            bucket.remove(other)
            # 本次写入尝试结束：还有存量则转到队尾，让等候中的其他机先换表
            if bucket:
                self._order.append(switch_id)
            else:
                self._pending.pop(switch_id, None)
            # 与 submit 等待线程在同一把锁内同步状态并唤醒
            self._cv.notify_all()

    def _finish_item(
        self,
        item: _Item,
        *,
        ok: bool,
        effective_round: int | None,
        error: Exception | None,
    ) -> None:
        # 调用方须持有 self._cv
        item.ok = ok
        item.effective_round = effective_round
        item.error = error
        item.done.set()

    # ------------------------------------------------------------------
    # 关闭：让排队中的请求立即失败，避免请求线程无限等待
    # ------------------------------------------------------------------
    def close(self) -> None:
        with self._cv:
            self._closed = True
            # 立即让所有排队项失败：worker 可能正阻塞在一次慢写入/测试闸门里，
            # 不能依赖它回到循环后才 drain，否则请求线程会被一直挂住
            self._drain_on_close()
            self._cv.notify_all()
        # worker 是 daemon 线程：在途尝试结束后它会看到 _closed 自行退出；
        # 这里只做有限等待，避免关闭流程被一个阻塞中的写入永久拖住，
        # 进程退出时仍存活的 daemon 线程会被自动回收
        self._worker.join(timeout=2)

    def _drain_on_close(self) -> None:
        for bucket in self._pending.values():
            for item in bucket:
                self._finish_item(
                    item,
                    ok=False,
                    effective_round=None,
                    error=QueueClosedError("服务正在关闭，上报未处理"),
                )
        self._pending.clear()
        self._order.clear()

    # ------------------------------------------------------------------
    # 运维/测试观察
    # ------------------------------------------------------------------
    def pending_summary(self) -> dict[str, int]:
        with self._cv:
            return {sw: len(items) for sw, items in self._pending.items()}

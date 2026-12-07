"""同命名空间 Pod 清单读取合批（coalescing batcher）。

发布高峰时多条流水线几乎同时核对同一命名空间内的不同 Job。每个核对原本都
各自调用一次 Kubernetes Pod 列表接口（labelSelector=job-name=<job>），Job 越多
列表查询越密。本模块把**同一命名空间内、时间窗口内到达的**多个核对请求合并为
一批，由一个领导者线程执行一次命名空间级 Pod 清单读取，批次内所有请求共享同一份
Pod 列表，再各自按 job-name 标签范围过滤、按 UID 归属核对。

语义保证（与需求逐条对应）：

1. 只按命名空间合批，不同命名空间互不影响（各自独立批次，失败也互相隔离）；
2. 首个请求创建批次后最多等待 ``max_wait_seconds`` 凑批，超时即开始读取；
   批次一旦开始读取（flushing）就不再接收新请求，后来者进入下一批；
3. 每笔核对仍独立读取自己的 Job 与暂存摘要，本模块只共享 Pod 清单读取；
4. 一次清单读取失败（ControlPlaneUnavailable）时，只让本批次内依赖它的核对
   返回待核实；其他命名空间的批次照常读取，后续批次会重新发起读取；
5. ``max_wait_seconds=0`` 时退化为立即读取（不合批），便于关闭该能力或做对照。

线程模型：FastAPI/uvicorn 的同步路由在线程池中执行，本类全部基于 threading
原语实现，不依赖事件循环，GET 与 POST 两个核对入口可直接复用。
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Protocol

logger = logging.getLogger("shard_verify.batcher")


class PodListSource(Protocol):
    def list_pods_for_job(self, namespace: str, job_name: str) -> list[dict[str, Any]]: ...


@dataclass(slots=True)
class _PendingBatch:
    """一个命名空间内正在凑批或正在读取的批次。"""

    namespace: str
    created_at: float
    max_wait_seconds: float
    # 凑批阶段用 cv 等待窗口结束或提前凑满；读取阶段后到的请求凭 flush_started 拒绝。
    cv: threading.Condition = field(default_factory=threading.Condition)
    members: list[str] = field(default_factory=list)
    flush_started: bool = False
    flush_done: bool = False
    pods: list[dict[str, Any]] | None = None
    error: Exception | None = None


class PodReadBatcher:
    """按命名空间合并 Pod 清单读取的合批器。

    ``source`` 只需提供 ``list_pods_for_job(namespace, job_name)``。批次读取时
    以批次内第一个 Job 名发起调用——服务端按 ``job-name`` 标签过滤，因此这里
    改为读取**整个命名空间**的 Pod 清单（见 :meth:`list_namespace_pods` 的实现），
    再由各核对按自己的 job-name 标签过滤。
    """

    def __init__(
        self,
        source: PodListSource,
        *,
        max_wait_seconds: float = 0.2,
        max_batch_size: int = 32,
    ) -> None:
        self._source = source
        self.max_wait_seconds = max(0.0, float(max_wait_seconds))
        self.max_batch_size = max(1, int(max_batch_size))
        self._lock = threading.Lock()
        # namespace -> 当前批次（凑批中或读取中）；读取完成后移除，后续请求开新批。
        self._batches: dict[str, _PendingBatch] = {}
        # 观测计数（仅用于 /api/v1/metrics 与演示对照，不参与核对语义）。
        self._ns_counters: dict[str, dict[str, int]] = {}
        self._counters_lock = threading.Lock()

    # ------------------------------------------------------------------ #
    # 观测计数
    # ------------------------------------------------------------------ #

    def _record_read(self, namespace: str, *, item_count: int, success: bool) -> None:
        with self._counters_lock:
            counters = self._ns_counters.setdefault(
                namespace, {"pod_list_calls": 0, "pods_returned": 0, "failed_reads": 0}
            )
            counters["pod_list_calls"] += 1
            if success:
                counters["pods_returned"] += int(item_count)
            else:
                counters["failed_reads"] += 1

    def metrics(self) -> dict[str, dict[str, int]]:
        """返回各命名空间累计的 Pod 清单读取次数、拉回 Pod 数与失败次数（快照）。"""
        with self._counters_lock:
            return {ns: dict(c) for ns, c in sorted(self._ns_counters.items())}

    def reset_metrics(self) -> None:
        with self._counters_lock:
            self._ns_counters.clear()

    # ------------------------------------------------------------------ #
    # 合批读取
    # ------------------------------------------------------------------ #

    def read_pods(self, namespace: str, job_name: str) -> list[dict[str, Any]]:
        """获取本核对所需的 Pod 列表。

        同命名空间内窗口中的请求共享一次读取；返回的是该命名空间的完整 Pod
        清单，调用方仍需按 job-name 标签范围自行过滤（核对规则保持不变）。
        读取失败时向同批所有成员抛出同一个 ``ControlPlaneUnavailable``。
        """
        if self.max_wait_seconds <= 0:
            return self._read_through(namespace, job_name)

        leader = False
        batch: _PendingBatch
        with self._lock:
            current = self._batches.get(namespace)
            if current is None or current.flush_started:
                # 当前没有在凑批的批次（不存在或已进入读取阶段）-> 开新批并成为领导者。
                batch = _PendingBatch(
                    namespace=namespace,
                    created_at=time.monotonic(),
                    max_wait_seconds=self.max_wait_seconds,
                )
                batch.members.append(job_name)
                self._batches[namespace] = batch
                leader = True
            else:
                # 加入仍在凑批窗口内的批次；凑满后由领导者提前开读。
                batch = current
                batch.members.append(job_name)
                if len(batch.members) >= self.max_batch_size:
                    batch.cv.acquire()
                    try:
                        batch.cv.notify_all()
                    finally:
                        batch.cv.release()

        if leader:
            self._run_as_leader(batch)
        else:
            self._await_flush(batch)

        if batch.error is not None:
            raise batch.error
        assert batch.pods is not None
        return list(batch.pods)

    def _run_as_leader(self, batch: _PendingBatch) -> None:
        """领导者：等待凑批窗口，然后执行唯一一次清单读取并唤醒全部成员。"""
        deadline = batch.created_at + batch.max_wait_seconds
        with batch.cv:
            while not batch.flush_started and len(batch.members) < self.max_batch_size:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                batch.cv.wait(timeout=remaining)
            # 窗口结束或提前凑满：开始读取，此后本批次拒绝新成员。
            batch.flush_started = True

        try:
            pods = self._fetch_namespace_pods(batch.namespace)
        except Exception as exc:  # noqa: BLE001 - 需把同一份失败回传给全批成员
            with batch.cv:
                batch.error = exc
                batch.flush_done = True
                batch.cv.notify_all()
            with self._lock:
                self._batches.pop(batch.namespace, None)
            logger.warning(
                "pod list batch read failed namespace=%s members=%d error=%s",
                batch.namespace,
                len(batch.members),
                exc,
            )
            return

        with batch.cv:
            batch.pods = pods
            batch.flush_done = True
            batch.cv.notify_all()
        with self._lock:
            self._batches.pop(batch.namespace, None)
        logger.info(
            "pod list batch flushed namespace=%s members=%d pods=%d",
            batch.namespace,
            len(batch.members),
            len(pods),
        )

    def _await_flush(self, batch: _PendingBatch) -> None:
        """跟随者：等待领导者完成读取（加入后批次保证不会被跳过）。"""
        with batch.cv:
            while not batch.flush_done:
                batch.cv.wait(timeout=1.0)

    def _read_through(self, namespace: str, job_name: str) -> list[dict[str, Any]]:
        """窗口配置为 0 时的直通路径：每次请求各自读取（用于对照/关闭合批）。"""
        try:
            pods = self._fetch_namespace_pods(namespace)
        except Exception:
            raise
        logger.info("pod list read-through namespace=%s job=%s pods=%d",
                    namespace, job_name, len(pods))
        return pods

    def _fetch_namespace_pods(self, namespace: str) -> list[dict[str, Any]]:
        """执行一次命名空间级 Pod 清单读取并记账。

        真实 K8s 客户端的 ``list_pods_for_job`` 带 job-name 标签选择器；为了让
        一批不同 Job 共享一次读取，这里优先使用客户端提供的命名空间全量列举
        能力（``list_namespace_pods``），不可用时退回任意成员的 job 选择器。
        """
        try:
            fetch_all = getattr(self._source, "list_namespace_pods", None)
            if callable(fetch_all):
                pods = fetch_all(namespace)
            else:
                # 兼容仅有 job 级列举的源（如测试替身）：以首个成员的标签范围读取。
                with self._lock:
                    current = self._batches.get(namespace)
                    first_job = current.members[0] if current and current.members else ""
                pods = self._source.list_pods_for_job(namespace, first_job)
        except Exception as exc:
            self._record_read(namespace, item_count=0, success=False)
            raise exc
        self._record_read(namespace, item_count=len(pods), success=True)
        return pods

    def close(self) -> None:
        """关闭合批器：唤醒所有仍在等待的成员，避免进程退出时线程悬挂。"""
        with self._lock:
            batches = list(self._batches.values())
        for batch in batches:
            with batch.cv:
                batch.flush_started = True
                if batch.error is None and batch.pods is None:
                    batch.error = RuntimeError("pod read batcher is closing")
                batch.flush_done = True
                batch.cv.notify_all()

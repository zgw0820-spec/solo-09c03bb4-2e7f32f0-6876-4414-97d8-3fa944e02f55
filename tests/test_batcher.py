"""Pod 清单读取合批器（app.batcher.PodReadBatcher）单测。

覆盖：
- 同命名空间窗口内多个 Job 共享一次读取；
- 已开始读取的批次不再接收新请求（迟到请求进下一批）；
- max_batch_size 凑满提前开读；
- 不同命名空间互不影响；
- 读取失败只影响本批成员、后续批次重新取数；
- max_wait_seconds=0 退化为逐请求直通；
- 观测计数 metrics/reset。
"""

from __future__ import annotations

import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.batcher import PodReadBatcher
from app.k8s_client import ControlPlaneUnavailable


class BlockingSource:
    """可阻塞的命名空间清单源：记录调用，支持按次数注入失败与门控释放。"""

    def __init__(self, *, fail_times: int = 0, hold_seconds: float = 0.0):
        self.calls: list[str] = []
        self._lock = threading.Lock()
        self._fail_times = fail_times
        self._hold_seconds = hold_seconds
        self._gate = threading.Event()
        self.entered = threading.Event()

    def release(self) -> None:
        self._gate.set()

    def list_namespace_pods(self, namespace: str) -> list[dict]:
        self.entered.set()
        with self._lock:
            self.calls.append(namespace)
            attempt = len(self.calls)
        if self._hold_seconds:
            # 等待门控或超时，模拟一次较慢的清单读取。
            self._gate.wait(timeout=self._hold_seconds)
        if attempt <= self._fail_times:
            raise ControlPlaneUnavailable("simulated 503", error_type="http_503")
        return [
            {"metadata": {"namespace": namespace, "name": f"pod-{namespace}-{attempt}",
                          "labels": {"job-name": "j1"}}}
        ]


def test_window_coalesces_jobs_in_same_namespace():
    source = BlockingSource()
    batcher = PodReadBatcher(source, max_wait_seconds=0.3, max_batch_size=32)
    results: dict[str, list] = {}

    def worker(job: str) -> None:
        results[job] = batcher.read_pods("ns-a", job)

    t1 = threading.Thread(target=worker, args=("job-1",))
    t1.start()
    # 确保首个请求已建批并进入等待窗口，再发第二个请求。
    time.sleep(0.05)
    t2 = threading.Thread(target=worker, args=("job-2",))
    t2.start()
    t1.join()
    t2.join()

    assert source.calls == ["ns-a"]  # 两个 Job 只触发一次命名空间清单读取
    assert len(results["job-1"]) == 1 and len(results["job-2"]) == 1
    metrics = batcher.metrics()["ns-a"]
    assert metrics["pod_list_calls"] == 1 and metrics["failed_reads"] == 0
    batcher.close()


def test_flushing_batch_rejects_late_member():
    source = BlockingSource(hold_seconds=5.0)
    batcher = PodReadBatcher(source, max_wait_seconds=0.2, max_batch_size=32)
    first_result: list[list] = []

    def leader() -> None:
        first_result.append(batcher.read_pods("ns-a", "job-1"))

    t1 = threading.Thread(target=leader)
    t1.start()
    assert source.entered.wait(1.0)  # 领导者已进入实际读取（批次 flush_started）

    late: list[list] = []
    t2 = threading.Thread(target=lambda: late.append(batcher.read_pods("ns-a", "job-late")))
    t2.start()
    time.sleep(0.1)
    # 第二批也开始读取后再统一放行，避免门控提前释放干扰时序。
    assert source.entered.wait(1.0)
    source.release()
    t1.join(2.0)
    t2.join(2.0)

    assert source.calls == ["ns-a", "ns-a"]  # 迟到者进了第二批 -> 两次读取
    assert first_result[0] and late[0]
    assert batcher.metrics()["ns-a"]["pod_list_calls"] == 2
    batcher.close()


def test_max_batch_size_triggers_early_flush():
    source = BlockingSource()
    batcher = PodReadBatcher(source, max_wait_seconds=5.0, max_batch_size=2)
    barrier = threading.Barrier(2)

    def worker(job: str) -> None:
        barrier.wait()
        batcher.read_pods("ns-a", job)

    t1 = threading.Thread(target=worker, args=("j1",))
    t2 = threading.Thread(target=worker, args=("j2",))
    started = time.monotonic()
    t1.start()
    t2.start()
    t1.join(2.0)
    t2.join(2.0)
    elapsed = time.monotonic() - started

    assert source.calls == ["ns-a"]  # 凑满 2 个立即开读，没有等 5s 窗口
    assert elapsed < 1.0
    batcher.close()


def test_different_namespaces_use_independent_batches():
    source = BlockingSource()
    batcher = PodReadBatcher(source, max_wait_seconds=0.3)

    def worker(namespace: str, job: str) -> None:
        batcher.read_pods(namespace, job)

    threads = [
        threading.Thread(target=worker, args=("ns-a", "j1")),
        threading.Thread(target=worker, args=("ns-b", "j2")),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(source.calls) == ["ns-a", "ns-b"]
    metrics = batcher.metrics()
    assert set(metrics) == {"ns-a", "ns-b"}
    assert all(c["pod_list_calls"] == 1 for c in metrics.values())
    batcher.close()


def test_read_failure_marks_all_batch_members_pending_then_recovers():
    source = BlockingSource(fail_times=1)
    batcher = PodReadBatcher(source, max_wait_seconds=0.2)
    errors: list[Exception] = []
    lock = threading.Lock()

    def worker(job: str) -> None:
        try:
            batcher.read_pods("ns-a", job)
        except Exception as exc:  # noqa: BLE001
            with lock:
                errors.append(exc)

    # 第一批：两个成员同时进入，共享一次失败的读取，都应收到同一个异常。
    t1 = threading.Thread(target=worker, args=("j1",))
    t2 = threading.Thread(target=worker, args=("j2",))
    t1.start()
    time.sleep(0.05)
    t2.start()
    t1.join()
    t2.join()
    assert len(errors) == 2
    assert all(isinstance(e, ControlPlaneUnavailable) for e in errors)
    assert batcher.metrics()["ns-a"]["failed_reads"] == 1

    # 后续批次重新取数（fail_times=1 已耗尽），恢复成功。
    pods = batcher.read_pods("ns-a", "j3")
    assert len(pods) == 1
    counters = batcher.metrics()["ns-a"]
    assert counters["failed_reads"] == 1 and counters["pod_list_calls"] == 2
    batcher.close()


def test_zero_wait_disables_coalescing():
    source = BlockingSource()
    batcher = PodReadBatcher(source, max_wait_seconds=0.0)

    batcher.read_pods("ns-a", "j1")
    batcher.read_pods("ns-a", "j2")

    assert source.calls == ["ns-a", "ns-a"]  # 直通：每请求各自读取
    assert batcher.metrics()["ns-a"]["pod_list_calls"] == 2
    batcher.close()


def test_metrics_reset():
    source = BlockingSource()
    batcher = PodReadBatcher(source, max_wait_seconds=0.0)
    batcher.read_pods("ns-a", "j1")
    assert batcher.metrics()
    batcher.reset_metrics()
    assert batcher.metrics() == {}
    batcher.close()


def test_fallback_to_job_scoped_source():
    """源没有 list_namespace_pods 时，退回 list_pods_for_job（仍只读取一次/批）。"""

    class JobScopedSource:
        def __init__(self) -> None:
            self.calls: list[tuple[str, str]] = []

        def list_pods_for_job(self, namespace: str, job_name: str) -> list[dict]:
            self.calls.append((namespace, job_name))
            return [{"metadata": {"name": "p", "labels": {"job-name": job_name}}}]

    source = JobScopedSource()
    batcher = PodReadBatcher(source, max_wait_seconds=0.3)
    out1 = batcher.read_pods("ns-a", "j1")
    assert source.calls == [("ns-a", "j1")]
    assert out1[0]["metadata"]["labels"]["job-name"] == "j1"
    batcher.close()

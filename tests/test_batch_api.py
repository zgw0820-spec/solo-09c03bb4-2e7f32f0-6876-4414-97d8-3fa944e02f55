"""合批核对的 FastAPI 接口测试：并发 GET/POST、失败隔离、恢复与指标。"""

from __future__ import annotations

import sys
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.config import Settings
from app.db import ReportStore
from app.k8s_client import ControlPlaneUnavailable
from app.main import create_app

from .factories import FakeK8s, make_job, make_pod

NS = "release-demo"


def _pod(uid: str, job: str, job_uid: str, index: int) -> dict:
    return make_pod(uid=uid, name=f"{job}-{index}", namespace=NS,
                    job_name=job, job_uid=job_uid, index=index)


def _multi_job_state() -> tuple[dict[str, dict], list[dict]]:
    jobs = {
        "job-a": make_job(namespace=NS, name="job-a", uid="uid-a", completions=1),
        "job-b": make_job(namespace=NS, name="job-b", uid="uid-b", completions=1),
        "job-c": make_job(namespace=NS, name="job-c", uid="uid-c", completions=1),
    }
    pods = [
        _pod("pa", "job-a", "uid-a", 0),
        _pod("pb", "job-b", "uid-b", 0),
        _pod("pc", "job-c", "uid-c", 0),
    ]
    return jobs, pods


@pytest.fixture()
def harness(tmp_path):
    jobs, pods = _multi_job_state()

    def _build(*, wait: float = 0.3, pod_read_error: Exception | None = None,
              extra_pods: list[dict] | None = None) -> tuple[TestClient, FakeK8s]:
        settings = Settings(
            db_path=str(tmp_path / "api.db"),
            pod_batch_max_wait_seconds=wait,
            pod_batch_max_size=32,
        )
        store = ReportStore(settings.db_path)
        store.init_schema()
        k8s = FakeK8s(
            job=jobs["job-a"],
            extra_jobs={k: v for k, v in jobs.items() if k != "job-a"},
            namespace_pods=pods + (extra_pods or []),
            pod_read_error=pod_read_error,
        )
        app = create_app(settings, store=store, k8s=k8s)
        return TestClient(app), k8s

    return _build, jobs, pods


def _report(job: str, job_uid: str, pod_uid: str) -> dict:
    return {
        "namespace": NS, "job_name": job, "job_uid": job_uid,
        "pod_name": f"{job}-0", "pod_uid": pod_uid, "index": 0,
        "summary_digest": "sha256:" + "0" * 64,
    }


def test_concurrent_get_verifications_share_one_pod_read(harness):
    build, jobs, pods = harness
    client, k8s = build()

    # 三笔核对各报齐自己的暂存摘要
    for job, pod_uid in (("job-a", "pa"), ("job-b", "pb"), ("job-c", "pc")):
        assert client.post("/api/v1/reports",
                           json=_report(job, jobs[job]["metadata"]["uid"], pod_uid)).status_code == 201

    barrier = threading.Barrier(3)
    outcomes: list[dict] = []
    lock = threading.Lock()

    def verify(job: str) -> None:
        barrier.wait()
        r = client.get(f"/api/v1/jobs/{NS}/{job}/verification")
        with lock:
            outcomes.append(r.json())

    threads = [threading.Thread(target=verify, args=(j,)) for j in ("job-a", "job-b", "job-c")]
    started = time.monotonic()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.monotonic() - started

    assert len(outcomes) == 3
    assert {o["job_name"] for o in outcomes} == {"job-a", "job-b", "job-c"}
    assert all(o["verification_status"] == "complete_consistent" for o in outcomes)
    # 三个不同 Job 的同批核对只产生一次命名空间 Pod 清单读取
    assert k8s.namespace_calls == [NS]
    metrics = client.get("/api/v1/metrics").json()
    assert metrics["per_namespace"][NS]["pod_list_calls"] == 1
    # 每笔核对仍按自己的 job-name 标签范围过滤，只看到自己的 1 个 Pod
    assert all(o["counts"]["kubernetes_pods_scanned"] == 1 for o in outcomes)
    assert elapsed < 3.0


def test_post_verify_joins_same_batch(harness):
    build, jobs, pods = harness
    client, k8s = build()
    client.post("/api/v1/reports", json=_report("job-a", "uid-a", "pa"))
    client.post("/api/v1/reports", json=_report("job-b", "uid-b", "pb"))

    # GET 与 POST 两个核对入口同时到达，应进入同一批次，共享一次读取。
    barrier = threading.Barrier(2)
    s_get: list = []
    s_post: list = []

    def get_verify() -> None:
        barrier.wait()
        s_get.append(client.get(f"/api/v1/jobs/{NS}/job-a/verification").json())

    def post_verify() -> None:
        barrier.wait()
        s_post.append(
            client.post("/api/v1/verify", json={"namespace": NS, "job_name": "job-b"}).json()
        )

    t1 = threading.Thread(target=get_verify)
    t2 = threading.Thread(target=post_verify)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert s_get[0]["verification_status"] == "complete_consistent"
    assert s_post[0]["verification_status"] == "complete_consistent"
    assert k8s.namespace_calls == [NS]  # GET + POST 同批，仅一次命名空间清单读取


def test_staggered_requests_form_separate_batches(harness):
    build, jobs, pods = harness
    client, k8s = build(wait=0.15)
    client.post("/api/v1/reports", json=_report("job-a", "uid-a", "pa"))
    client.post("/api/v1/reports", json=_report("job-b", "uid-b", "pb"))

    # 第一笔单独发，等它批次窗口结束并读完
    r1 = client.get(f"/api/v1/jobs/{NS}/job-a/verification").json()
    assert r1["verification_status"] == "complete_consistent"
    # 错峰：晚于窗口到达，必须开新批并重新读取
    time.sleep(0.25)
    r2 = client.post("/api/v1/verify", json={"namespace": NS, "job_name": "job-b"}).json()
    assert r2["verification_status"] == "complete_consistent"

    assert k8s.namespace_calls == [NS, NS]
    metrics = client.get("/api/v1/metrics").json()
    assert metrics["per_namespace"][NS]["pod_list_calls"] == 2


def test_batch_read_failure_pending_then_recovers(harness):
    build, jobs, pods = harness
    failure = ControlPlaneUnavailable("simulated outage", error_type="http_503")
    client, k8s = build(pod_read_error=failure)
    client.post("/api/v1/reports", json=_report("job-a", "uid-a", "pa"))

    barrier = threading.Barrier(2)
    results: list[dict] = []
    lock = threading.Lock()

    def verify(job: str) -> None:
        barrier.wait()
        r = client.get(f"/api/v1/jobs/{NS}/{job}/verification")
        with lock:
            results.append(r.json())

    threads = [threading.Thread(target=verify, args=(j,)) for j in ("job-a", "job-b")]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # 清单读取失败：同批所有核对都返回待核实
    assert len(results) == 2
    assert all(r["verification_status"] == "pending_verification" for r in results)
    assert all(r["gate_decision"] == "UNVERIFIED" for r in results)
    assert all(r["control_plane"]["reachable"] is False for r in results)
    assert all(r["staged_report_count"] == (1 if r["job_name"] == "job-a" else 0) for r in results)
    assert k8s.namespace_calls == [NS]
    assert client.get("/api/v1/metrics").json()["per_namespace"][NS]["failed_reads"] == 1

    # 恢复：后续批次重新取数
    k8s.pod_read_error = None
    client.post("/api/v1/reports", json=_report("job-b", "uid-b", "pb"))
    recovered = client.get(f"/api/v1/jobs/{NS}/job-b/verification").json()
    assert recovered["verification_status"] == "complete_consistent"
    metrics = client.get("/api/v1/metrics").json()["per_namespace"][NS]
    assert metrics["failed_reads"] == 1 and metrics["pod_list_calls"] == 2


def test_other_namespace_unaffected_by_failed_batch(tmp_path):
    settings = Settings(db_path=str(tmp_path / "api.db"),
                        pod_batch_max_wait_seconds=0.3)
    store = ReportStore(settings.db_path)
    store.init_schema()
    job_ns1 = make_job(namespace="ns1", name="j1", uid="u1", completions=1)
    job_ns2 = make_job(namespace="ns2", name="j2", uid="u2", completions=1)
    pod_ns2 = make_pod(uid="p2", name="j2-0", namespace="ns2", job_name="j2",
                       job_uid="u2", index=0)

    class SelectiveFailure(FakeK8s):
        def list_namespace_pods(self, namespace: str) -> list[dict]:
            self.namespace_calls.append(namespace)
            if namespace == "ns1":
                raise ControlPlaneUnavailable("ns1 outage", error_type="http_503")
            return [dict(pod_ns2)]

    k8s = SelectiveFailure(job=job_ns1, extra_jobs={"j2": job_ns2})
    client = TestClient(create_app(settings, store=store, k8s=k8s))
    client.post("/api/v1/reports", json={
        "namespace": "ns2", "job_name": "j2", "job_uid": "u2",
        "pod_name": "j2-0", "pod_uid": "p2", "index": 0,
        "summary_digest": "sha256:" + "0" * 64,
    })

    # 两个命名空间的核对同时到达，各自独立成批：ns1 批次读取失败 -> 待核实；
    # ns2 批次照常读取并核对成功，互不影响。
    barrier = threading.Barrier(2)
    s_bad: list = []
    s_good: list = []

    def bad_ns() -> None:
        barrier.wait()
        s_bad.append(client.get("/api/v1/jobs/ns1/j1/verification").json())

    def good_ns() -> None:
        barrier.wait()
        s_good.append(client.get("/api/v1/jobs/ns2/j2/verification").json())

    t1 = threading.Thread(target=bad_ns)
    t2 = threading.Thread(target=good_ns)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert s_bad[0]["verification_status"] == "pending_verification"
    assert s_good[0]["verification_status"] == "complete_consistent"
    assert sorted(k8s.namespace_calls) == ["ns1", "ns2"]
    metrics = client.get("/api/v1/metrics").json()["per_namespace"]
    assert metrics["ns1"]["failed_reads"] == 1
    assert metrics["ns2"]["pod_list_calls"] == 1 and metrics["ns2"]["failed_reads"] == 0


def test_batching_disabled_with_zero_wait(harness):
    build, jobs, pods = harness
    client, k8s = build(wait=0.0)
    client.post("/api/v1/reports", json=_report("job-a", "uid-a", "pa"))
    client.post("/api/v1/reports", json=_report("job-b", "uid-b", "pb"))

    client.get(f"/api/v1/jobs/{NS}/job-a/verification")
    client.get(f"/api/v1/jobs/{NS}/job-b/verification")

    # 关闭合批后逐请求读取
    assert k8s.namespace_calls == [NS, NS]
    meta = client.get("/api/v1/meta").json()["pod_list_batching"]
    assert meta["enabled"] is False

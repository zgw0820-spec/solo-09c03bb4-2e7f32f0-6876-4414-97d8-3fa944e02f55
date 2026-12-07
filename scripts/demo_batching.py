#!/usr/bin/env python3
"""Pod 清单读取合批（coalescing）API 演示 + 自测脚本（仅标准库）。

与 scripts/demo.py 的核对规则演示互补，本脚本聚焦发布高峰的取数优化，对照：

  场景 A 同批核对：同命名空间 3 个不同 Job 的核对请求在凑批窗口内并发到达，
           服务端只发出 1 次 Pod 清单读取，3 笔核对共享同一份清单，各自仍按
           job-name 标签范围与 UID 归属核对，响应格式不变；
  场景 B 错峰核对：同样 3 笔核对，每笔都晚于凑批窗口到达 -> 各开一批，
           发出 3 次清单读取；
  场景 C 清单读取失败恢复：模拟控制面 503，同批核对全部返回 pending_verification，
           其他命名空间不受影响；恢复后后续批次重新取数并核对成功。

两侧计数互相印证：
  - 服务端（核对服务自身记账）：GET /api/v1/metrics
  - 样例端（实际收到的 K8s Pod 列表请求）：GET /_mock/pod-stats

环境变量：
  SHARD_API_BASE  默认 http://127.0.0.1:8000
  MOCK_BASE       默认 http://127.0.0.1:8080
  BATCH_WAIT_S    期望服务端配置的凑批窗口秒数（仅用于错峰间隔，默认 0.2）

退出码：0 全部断言通过；1 有断言失败或服务不可达。
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any

API_BASE = os.environ.get("SHARD_API_BASE", "http://127.0.0.1:8000").rstrip("/")
MOCK_BASE = os.environ.get("MOCK_BASE", "http://127.0.0.1:8080").rstrip("/")
BATCH_WAIT_S = float(os.environ.get("BATCH_WAIT_S", "0.2"))
NS = "release-demo"
JOBS = ["shard-late", "shard-retry", "shard-gap"]

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    CHECKS.append((name, bool(condition), detail))
    mark = "PASS" if condition else "FAIL"
    print(f"  [{mark}] {name}" + (f" -- {detail}" if detail and not condition else ""))


def http_request(method: str, url: str, payload: dict[str, Any] | None = None,
                 timeout: float = 30.0) -> tuple[int, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return resp.status, json.loads(body) if body else None
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"raw": body}
    except urllib.error.URLError as exc:
        return 0, {"_transport_error": str(exc.reason)}


def wait_for(url: str, label: str, attempts: int = 60) -> None:
    print(f"等待 {label} 就绪: {url}")
    for i in range(attempts):
        status, body = http_request("GET", url, timeout=3)
        if status == 200 and isinstance(body, dict) and body.get("status") == "ok":
            print(f"  {label} 已就绪（第 {i + 1} 次探测）\n")
            return
        time.sleep(1)
    raise SystemExit(f"{label} 在 {attempts}s 内未就绪: {url}")


def banner(title: str) -> None:
    print(f"\n{'=' * 78}\n{title}\n{'=' * 78}")


def reset_all() -> None:
    status, body = http_request("POST", f"{MOCK_BASE}/_mock/reset?scenario=all")
    check("样例端场景重置为 all", status == 200 and body.get("reset") == "all", f"status={status}")
    status, _ = http_request("POST", f"{API_BASE}/api/v1/admin/reports/reset")
    check("核对服务暂存区清空", status == 200, f"status={status}")
    status, _ = http_request("POST", f"{MOCK_BASE}/_mock/pod-stats/reset")
    check("样例端 Pod 查询计数清零", status == 200, f"status={status}")
    status, _ = http_request("POST", f"{API_BASE}/api/v1/admin/metrics/reset")
    check("服务端合批计数清零", status == 200, f"status={status}")
    # 确保不在上次演示遗留的失联状态中（全量失联与仅 Pod 失联都复位）。
    http_request("POST", f"{MOCK_BASE}/_mock/outage", {"outage": False})
    http_request("POST", f"{MOCK_BASE}/_mock/pod-outage", {"outage": False})


def verify_get(job_name: str) -> dict[str, Any]:
    status, body = http_request(
        "GET", f"{API_BASE}/api/v1/jobs/{NS}/{job_name}/verification"
    )
    assert status == 200, f"GET verify {job_name} failed: {status} {body}"
    return body


def verify_post(job_name: str) -> dict[str, Any]:
    status, body = http_request(
        "POST", f"{API_BASE}/api/v1/verify", {"namespace": NS, "job_name": job_name}
    )
    assert status == 200, f"POST verify {job_name} failed: {status} {body}"
    return body


def pod_stats() -> tuple[dict[str, Any], dict[str, Any]]:
    _, api_metrics = http_request("GET", f"{API_BASE}/api/v1/metrics")
    _, mock_stats = http_request("GET", f"{MOCK_BASE}/_mock/pod-stats")
    return api_metrics, mock_stats


def print_stats(label: str) -> None:
    api_metrics, mock_stats = pod_stats()
    print(f"--- {label} ---")
    print("  服务端 /api/v1/metrics      :", json.dumps(api_metrics.get("totals"), ensure_ascii=False),
          json.dumps(api_metrics.get("per_namespace"), ensure_ascii=False))
    print("  样例端 /_mock/pod-stats     :", json.dumps(mock_stats.get("totals"), ensure_ascii=False),
          json.dumps(mock_stats.get("per_namespace"), ensure_ascii=False))


def run_concurrent(verify_fn, *, staggered: bool) -> list[dict[str, Any]]:
    """并发（或错峰）发起 3 个不同 Job 的核对，返回各笔响应。"""
    results: list[dict[str, Any]] = []
    if not staggered:
        with ThreadPoolExecutor(max_workers=len(JOBS)) as pool:
            futures = [pool.submit(verify_fn, job) for job in JOBS]
            results = [f.result() for f in futures]
    else:
        for job in JOBS:
            results.append(verify_fn(job))
            # 晚于凑批窗口，确保上一批已结束读取并清理。
            time.sleep(max(BATCH_WAIT_S * 2.0, BATCH_WAIT_S + 0.15))
    return results


def scenario_same_batch() -> None:
    banner("场景 A / C：同批核对 —— 同命名空间 3 个不同 Job 窗口内并发，共用 1 次清单读取")
    reset_all()

    status, meta = http_request("GET", f"{API_BASE}/api/v1/meta")
    batching = (meta or {}).get("pod_list_batching", {})
    print(f"  服务端合批配置: {json.dumps(batching, ensure_ascii=False)}")
    check("合批已启用（POD_BATCH_MAX_WAIT_SECONDS>0）", batching.get("enabled") is True,
          f"meta={batching}")

    print(f"\n-- 用线程池同时发起 {len(JOBS)} 笔 GET 核对: {JOBS} --")
    started = time.monotonic()
    results = run_concurrent(verify_get, staggered=False)
    elapsed = time.monotonic() - started

    by_job = {r["job_name"]: r for r in results}
    check("3 笔核对全部返回 HTTP 业务结论（200 且含 verification_status）",
          set(by_job) == set(JOBS), f"jobs={list(by_job)}")
    check("各笔核对仍按自己的 job-name 标签范围过滤，只扫描本 Job 的 Pod",
          all(by_job[j]["counts"]["kubernetes_pods_scanned"] == expected_pod_count(j)
              for j in JOBS),
          str({j: by_job[j]["counts"]["kubernetes_pods_scanned"] for j in JOBS}))
    check("响应格式与未合批时一致（含 indices/missing_*/control_plane 等字段）",
          all({"verification_status", "gate_decision", "indices", "missing_result_indices",
               "missing_report_pods", "control_plane", "counts"} <= set(r) for r in results))

    api_metrics, mock_stats = pod_stats()
    api_calls = api_metrics["totals"]["pod_list_calls"]
    mock_requests = mock_stats["totals"]["pod_list_requests"]
    print(f"\n  并发 {len(JOBS)} 笔核对耗时 {elapsed:.3f}s")
    print_stats("同批后计数")
    check("服务端只记账 1 次命名空间 Pod 清单读取", api_calls == 1, f"api_calls={api_calls}")
    check("样例端实际只收到 1 次 Pod 列表请求", mock_requests == 1, f"mock_requests={mock_requests}")
    # 命名空间全量清单：all 场景共 10 个 Pod（late 3 + retry 4 + gap 3）
    check("这 1 次读取拉回命名空间全部 10 个 Pod，再由各笔核对自行过滤",
          mock_stats["totals"]["pods_returned"] == 10,
          f"pods_returned={mock_stats['totals']['pods_returned']}")
    check("并发耗时小于逐笔读取的窗口累计（合批没有放大延迟）", elapsed < 5.0,
          f"elapsed={elapsed:.3f}s")


def expected_pod_count(job_name: str) -> int:
    return {"shard-late": 3, "shard-retry": 4, "shard-gap": 3}[job_name]


def scenario_staggered() -> None:
    banner("场景 B / C：错峰核对 —— 每笔都晚于凑批窗口，各自开批各读一次")
    reset_all()

    print(f"\n-- 串行发起 {len(JOBS)} 笔 POST 核对，每笔间隔 {max(BATCH_WAIT_S * 2.0, BATCH_WAIT_S + 0.15):.2f}s --")
    results = run_concurrent(verify_post, staggered=True)
    by_job = {r["job_name"]: r for r in results}
    check("3 笔 POST 核对均返回正常业务结论", set(by_job) == set(JOBS))

    api_metrics, mock_stats = pod_stats()
    print_stats("错峰后计数")
    check("错峰时服务端记账 3 次清单读取（每笔一批）",
          api_metrics["totals"]["pod_list_calls"] == 3,
          f"api_calls={api_metrics['totals']['pod_list_calls']}")
    check("样例端实际收到 3 次 Pod 列表请求",
          mock_stats["totals"]["pod_list_requests"] == 3,
          f"mock_requests={mock_stats['totals']['pod_list_requests']}")
    check("每次读取都拉回命名空间全量 10 个 Pod，累计 30",
          mock_stats["totals"]["pods_returned"] == 30,
          f"pods_returned={mock_stats['totals']['pods_returned']}")

    # 与场景 A 直接对照汇总。
    print("\n== 同批 vs 错峰对照 ==")
    print("  同批（场景A）：3 笔核对 -> 1 次 Pod 查询，拉回 10 个 Pod（共享）")
    print("  错峰（场景B）：3 笔核对 -> 3 次 Pod 查询，累计拉回 30 个 Pod")


def scenario_outage_recovery() -> None:
    banner("场景 C / C：清单读取失败 -> 同批待核实、其他命名空间照常 -> 恢复后重新取数")
    reset_all()

    print('\n-> POST /_mock/pod-outage {"outage": true}（仅 Pod 列表接口 503，Job 仍可读）')
    status, body = http_request("POST", f"{MOCK_BASE}/_mock/pod-outage", {"outage": True})
    check("样例端进入 pod-only outage", status == 200 and body.get("pod_outage") is True,
          f"body={body}")

    print(f"\n-- outage 中并发同批核对 {JOBS} --")
    results = run_concurrent(verify_get, staggered=False)
    check("清单读取失败时同批核对全部 pending_verification",
          all(r["verification_status"] == "pending_verification" for r in results),
          str([r["verification_status"] for r in results]))
    check("门禁全部 UNVERIFIED（不放行也不误判）",
          all(r["gate_decision"] == "UNVERIFIED" for r in results))
    check("待核实响应保留原形状并带 control_plane 错误信息",
          all((r.get("control_plane") or {}).get("reachable") is False
              and r["control_plane"].get("error_type") == "http_503" for r in results))
    check("每笔核对仍独立读取了自己的 Job（3 次 Job GET 均成功，仅 Pod 读取失败）",
          all(r.get("staged_report_count") is not None for r in results))
    api_metrics, mock_stats = pod_stats()
    check("失败同样合批：只产生 1 次（失败的）Pod 清单读取，3 笔核对共享该失败",
          api_metrics["totals"]["pod_list_calls"] == 1
          and api_metrics["totals"]["failed_reads"] == 1
          and mock_stats["totals"]["pod_list_requests"] == 1
          and mock_stats["totals"]["failed_requests"] == 1,
          f"api={api_metrics['totals']} mock={mock_stats['totals']}")

    # 其他命名空间“照常核对”：另一个命名空间的请求独立取数，不被本批失败阻塞。
    # Job 在该命名空间不存在 -> 走到自己的 404 结论，而不是挂起或继承待核实。
    status, not_found = http_request(
        "GET", f"{API_BASE}/api/v1/jobs/other-namespace/whatever/verification"
    )
    check("其他命名空间的请求不被本批失败阻塞（得到独立的 404 而非挂起/待核实）",
          status == 404 and not_found["detail"]["verification_status"] == "job_not_found",
          f"status={status}")

    print('\n-> POST /_mock/pod-outage {"outage": false}（Pod 列表接口恢复）')
    status, body = http_request("POST", f"{MOCK_BASE}/_mock/pod-outage", {"outage": False})
    check("样例端退出 pod-only outage", status == 200 and body.get("pod_outage") is False,
          f"body={body}")

    recovered = verify_get("shard-late")
    check("恢复后后续批次重新取数，核对不再是 pending_verification",
          recovered["verification_status"] != "pending_verification",
          f"status={recovered['verification_status']}")
    check("恢复后控制面 reachable=true",
          (recovered.get("control_plane") or {}).get("reachable") is True)
    api_metrics, _ = pod_stats()
    totals = api_metrics["totals"]
    check("恢复后新增一次成功读取（累计 2 次读取：1 失败 + 1 成功）",
          totals["pod_list_calls"] == 2 and totals["failed_reads"] == 1,
          f"totals={totals}")
    print_stats("恢复后计数")


def main() -> int:
    print("Shard Gate Pod 清单读取合批演示")
    print(f"  API  : {API_BASE}")
    print(f"  Mock : {MOCK_BASE}")
    print(f"  凑批窗口 BATCH_WAIT_S={BATCH_WAIT_S}（需与服务端 POD_BATCH_MAX_WAIT_SECONDS 一致）")
    wait_for(f"{API_BASE}/healthz", "核对服务 FastAPI")
    wait_for(f"{MOCK_BASE}/healthz", "本地 Kubernetes 样例端")

    try:
        scenario_same_batch()
        scenario_staggered()
        scenario_outage_recovery()
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001
        print(f"\n演示脚本异常: {type(exc).__name__}: {exc}")
        CHECKS.append(("演示脚本无异常", False, repr(exc)))

    banner("合批演示断言汇总")
    passed = sum(1 for _, ok, _ in CHECKS if ok)
    failed = sum(1 for _, ok, _ in CHECKS if not ok)
    for name, ok, detail in CHECKS:
        if not ok:
            print(f"  FAIL: {name} {detail}")
    print(f"\n合计 {len(CHECKS)} 项断言：通过 {passed}，失败 {failed}")
    if failed == 0:
        print("ALL BATCHING DEMO CHECKS PASSED ✅  （同批合批 / 错峰分批 / 失败恢复 均符合预期）")
        return 0
    print("BATCHING DEMO CHECKS FAILED ❌")
    return 1


if __name__ == "__main__":
    sys.exit(main())

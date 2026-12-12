#!/usr/bin/env python3
"""
Automated Spark Fault-Tolerance Benchmark (3 runs) on Kubernetes.

For each run:
1. Ensures 4 spark-worker pods are Ready.
2. Runs heavy aggregation (1 warm-up + 1 measured run) via `run_one_exp.sh`.
3. Waits strictly until warm-up finishes (`[warmup 1/1]`), then monitors the
   Spark UI REST API (port 4040) inside spark-master at 250ms intervals.
4. Triggers `kubectl delete pod --grace-period=0 --force` on 1 worker pod ONLY
   when an active post-warmup shuffle stage (`stageId >= 12`) has
   `shuffleReadBytes > 0` and `numActiveTasks > 0`.
5. Measures Kubernetes pod replacement Ready time, collects Spark job duration,
   stage/task failure metrics, checksums, and saves both `fault_recovery.log`
   and `results.json` under `experiments/fault-tolerance/`.
"""

import argparse
import datetime as dt
import json
import os
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional, Tuple


REPO_ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = REPO_ROOT / "experiments" / "fault-tolerance"
BASELINE_W4_PATH = REPO_ROOT / "experiments" / "scale-out" / "w4.json"


def utc_now_str() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def run_cmd(cmd: List[str], check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, check=check)


def get_pod_name(namespace: str, label: str) -> str:
    cp = run_cmd([
        "kubectl", "get", "pods", "-n", namespace,
        "-l", label,
        "-o", "jsonpath={.items[0].metadata.name}",
    ])
    name = cp.stdout.strip()
    if not name:
        raise RuntimeError(f"No pod found for label {label} in namespace {namespace}")
    return name


def get_ready_worker_pods(namespace: str) -> List[str]:
    cp = run_cmd([
        "kubectl", "get", "pods", "-n", namespace,
        "-l", "app=spark-worker",
        "-o", "json",
    ])
    data = json.loads(cp.stdout)
    ready = []
    for item in data.get("items", []):
        if item.get("metadata", {}).get("deletionTimestamp"):
            continue
        conds = item.get("status", {}).get("conditions", [])
        if any(c.get("type") == "Ready" and c.get("status") == "True" for c in conds):
            ready.append(item["metadata"]["name"])
    return sorted(ready)


def ensure_workers_ready(namespace: str, replicas: int = 4, timeout_sec: int = 180) -> List[str]:
    run_cmd(["kubectl", "scale", "deployment/spark-worker", "-n", namespace, f"--replicas={replicas}"])
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        pods = get_ready_worker_pods(namespace)
        if len(pods) == replicas:
            return pods
        time.sleep(1.0)
    raise TimeoutError(f"Timed out waiting for {replicas} spark-worker pods to be Ready")


def wait_for_replacement_pod(namespace: str, old_pods: List[str], replicas: int = 4, timeout_sec: int = 120) -> Tuple[str, float]:
    t0 = time.perf_counter()
    old_set = set(old_pods)
    while time.perf_counter() - t0 < timeout_sec:
        current = get_ready_worker_pods(namespace)
        if len(current) >= replicas:
            new_pods = [p for p in current if p not in old_set]
            if new_pods:
                return new_pods[0], round(time.perf_counter() - t0, 2)
        time.sleep(0.3)
    return "timeout", round(time.perf_counter() - t0, 2)


def stage_watcher_script(min_stage_id: int) -> str:
    """Python one-liner executed inside spark-master to poll Spark UI REST API."""
    return (
        "import json, sys, time, urllib.request\n"
        f"MIN_STAGE = {min_stage_id}\n"
        "while True:\n"
        "    try:\n"
        "        apps = json.loads(urllib.request.urlopen('http://127.0.0.1:4040/api/v1/applications', timeout=2).read())\n"
        "        if apps:\n"
        "            app_id = apps[0]['id']\n"
        "            stages = json.loads(urllib.request.urlopen(\n"
        "                f'http://127.0.0.1:4040/api/v1/applications/{app_id}/stages?status=active', timeout=2\n"
        "            ).read())\n"
        "            for st in sorted(stages, key=lambda x: x.get('stageId', -1)):\n"
        "                sid = int(st.get('stageId', -1))\n"
        "                shuf = int(st.get('shuffleReadBytes', 0))\n"
        "                act = int(st.get('numActiveTasks', 0))\n"
        "                comp = int(st.get('numCompleteTasks', 0))\n"
        "                if sid >= MIN_STAGE and shuf > 0 and act > 0:\n"
        "                    print(f'TRIGGER stageId={sid} shuffleReadBytes={shuf} activeTasks={act} completeTasks={comp}', flush=True)\n"
        "                    sys.exit(0)\n"
        "    except Exception:\n"
        "        pass\n"
        "    time.sleep(0.25)\n"
    )


def run_single_fault_trial(
    run_idx: int,
    namespace: str,
    master_pod: str,
    min_stage_id: int,
) -> Tuple[Dict, List[str]]:
    logs: List[str] = []
    header = f"=== Fault Tolerance Run {run_idx} ({utc_now_str()}) ==="
    print(header, flush=True)
    logs.append(header)

    ready_pods = ensure_workers_ready(namespace, replicas=4)
    # Give Spark workers 3 seconds to finish registering with Spark Master
    time.sleep(3.0)
    victim_pod = ready_pods[(run_idx - 1) % len(ready_pods)]

    warmup_done = threading.Event()
    spark_lines: List[str] = []

    spark_cmd = [
        "kubectl", "exec", "-n", namespace, master_pod, "--",
        "/bin/sh", "/tmp/run_one_exp.sh", "fault-tolerance", "4", "1", "1",
    ]
    spark_proc = subprocess.Popen(
        spark_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )

    def read_spark_output():
        assert spark_proc.stdout is not None
        for line in spark_proc.stdout:
            line = line.rstrip("\r\n")
            spark_lines.append(line)
            if "[warmup 1/1]" in line:
                print(f"  [run {run_idx}] {line}", flush=True)
                warmup_done.set()
            elif any(k in line for k in ("Lost executor", "Lost task", "FetchFailed", "ERROR TaskSchedulerImpl", "[exp]")):
                print(f"  [run {run_idx}] {line}", flush=True)

    reader_thread = threading.Thread(target=read_spark_output, daemon=True)
    reader_thread.start()

    # Wait strictly for warm-up to finish before starting the shuffle-stage watcher
    while not warmup_done.is_set():
        if spark_proc.poll() is not None:
            reader_thread.join(timeout=5)
            tail = "\n".join(spark_lines[-20:])
            raise RuntimeError(f"Spark job exited prematurely during warm-up (rc={spark_proc.returncode}):\n{tail}")
        time.sleep(0.3)

    # Now poll Spark UI REST API inside spark-master until stageId >= min_stage_id & shuffleReadBytes > 0
    watcher_cmd = [
        "kubectl", "exec", "-n", namespace, master_pod, "--",
        "python3", "-c", stage_watcher_script(min_stage_id),
    ]
    watcher_proc = subprocess.Popen(
        watcher_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    trigger_line: Optional[str] = None
    while watcher_proc.poll() is None:
        if spark_proc.poll() is not None:
            watcher_proc.kill()
            break
        time.sleep(0.2)

    if watcher_proc.stdout is not None:
        out = watcher_proc.stdout.read().strip()
        if out.startswith("TRIGGER"):
            trigger_line = out

    kill_utc = ""
    pod_recovery_sec = -1.0
    replacement_pod = ""

    if trigger_line:
        kill_utc = utc_now_str()
        msg_trigger = f"[inject] {kill_utc} | {trigger_line}"
        msg_kill = f"[inject] {kill_utc} | Force-deleting worker pod {victim_pod}"
        print(f"  {msg_trigger}", flush=True)
        print(f"  {msg_kill}", flush=True)
        logs.append(msg_trigger)
        logs.append(msg_kill)

        run_cmd([
            "kubectl", "delete", "pod", victim_pod, "-n", namespace,
            "--grace-period=0", "--force",
        ], check=False)

        replacement_pod, pod_recovery_sec = wait_for_replacement_pod(namespace, ready_pods, replicas=4)
        msg_rec = f"[inject] {utc_now_str()} | Replacement pod {replacement_pod} Ready in {pod_recovery_sec:.2f}s"
        print(f"  {msg_rec}", flush=True)
        logs.append(msg_rec)
    else:
        msg_miss = f"[inject] {utc_now_str()} | WARNING: Spark job finished before stageId>={min_stage_id} shuffleReadBytes>0 triggered"
        print(f"  {msg_miss}", flush=True)
        logs.append(msg_miss)

    rc = spark_proc.wait()
    reader_thread.join(timeout=10)
    logs.extend(spark_lines)

    if rc != 0:
        raise RuntimeError(f"Spark job failed on run {run_idx} with exit code {rc}")

    # Copy per-run JSON output from spark-master
    local_run_json = OUT_DIR / f"_run{run_idx}_raw.json"
    run_cmd([
        "kubectl", "cp",
        f"{namespace}/{master_pod}:/tmp/exp_out/fault-tolerance_w4.json",
        str(local_run_json.relative_to(REPO_ROOT)),
    ])
    raw = json.loads(local_run_json.read_text(encoding="utf-8"))
    local_run_json.unlink(missing_ok=True)

    # Extract concise fault evidence from Spark logs
    lost_exec_lines = [l for l in spark_lines if "Lost executor" in l]
    lost_task_lines = [l for l in spark_lines if "Lost task" in l or "FetchFailed" in l]

    detail = {
        "run": run_idx,
        "trigger": trigger_line or "NOT_TRIGGERED",
        "kill_utc": kill_utc,
        "victim_pod": victim_pod,
        "replacement_pod": replacement_pod,
        "pod_recovery_sec": pod_recovery_sec,
        "warmup_sec": raw["warmup_times_sec"][0],
        "fault_run_sec": raw["timing"]["times_sec"][0],
        "checksum": raw["checksum"],
        "lost_executor_events": len(lost_exec_lines),
        "lost_task_or_fetch_events": len(lost_task_lines),
        "stage_metrics_post_warmup": [
            {
                "stageId": s["stageId"],
                "attemptId": s["attemptId"],
                "status": s["status"],
                "numTasks": s["numTasks"],
                "numCompleteTasks": s["numCompleteTasks"],
                "numFailedTasks": s["numFailedTasks"],
                "shuffleReadBytes": s["shuffleReadBytes"],
                "shuffleWriteBytes": s["shuffleWriteBytes"],
            }
            for s in raw.get("stage_metrics", [])
            if int(s.get("stageId", -1)) >= 10
        ],
    }
    return detail, logs


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Spark fault-tolerance experiment with shuffle-stage pod deletion.")
    parser.add_argument("--namespace", default="bigdata")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--min-stage-id", type=int, default=12, help="Minimum post-warmup Spark stageId (default: 12)")
    parser.add_argument("--keep-workers", action="store_true", help="Do not scale spark-worker back to 0 after completion")
    args = parser.parse_args()

    os.chdir(REPO_ROOT)
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    baseline_p50 = 53.185
    if BASELINE_W4_PATH.exists():
        w4 = json.loads(BASELINE_W4_PATH.read_text(encoding="utf-8"))
        baseline_p50 = float(w4["timing"]["p50_sec"])

    master_pod = get_pod_name(args.namespace, "app=spark-master")
    print(f"[setup] Copying experiment scripts into {master_pod}...", flush=True)
    run_cmd(["kubectl", "cp", "experiments/run_spark_experiments.py", f"{args.namespace}/{master_pod}:/tmp/run_spark_experiments.py"])
    run_cmd(["kubectl", "cp", "experiments/run_one_exp.sh", f"{args.namespace}/{master_pod}:/tmp/run_one_exp.sh"])
    run_cmd(["kubectl", "exec", "-n", args.namespace, master_pod, "--", "sh", "-c", "tr -d '\\r' < /tmp/run_one_exp.sh > /tmp/run_one_exp.sh.tmp && mv /tmp/run_one_exp.sh.tmp /tmp/run_one_exp.sh && chmod +x /tmp/run_one_exp.sh && mkdir -p /tmp/exp_out"])

    all_details: List[Dict] = []
    all_logs: List[str] = []

    try:
        for r in range(1, args.runs + 1):
            detail, logs = run_single_fault_trial(r, args.namespace, master_pod, args.min_stage_id)
            all_details.append(detail)
            all_logs.extend(logs)
            all_logs.append("")
    finally:
        if not args.keep_workers:
            print("[cleanup] Scaling spark-worker back to 0 replicas...", flush=True)
            run_cmd(["kubectl", "scale", "deployment/spark-worker", "-n", args.namespace, "--replicas=0"], check=False)

    times = [d["fault_run_sec"] for d in all_details]
    p50 = round(statistics.median(times), 3)
    expected_checksum = {"groups": 10220236, "total_events": 75367614, "sum_uniq_actors": 14451564}
    all_match = all(d["checksum"] == expected_checksum for d in all_details)
    all_triggered = all(d["trigger"].startswith("TRIGGER") for d in all_details)

    summary = {
        "experiment": "fault-tolerance",
        "workers": 4,
        "methodology": (
            "Each run executes 1 warm-up run followed by 1 measured warm run. "
            "Only after warm-up finishes ([warmup 1/1]), 1 spark-worker pod is force-deleted "
            f"when an active shuffle stage (stageId>={args.min_stage_id}) has shuffleReadBytes>0 "
            "and numActiveTasks>0 via Spark UI REST API."
        ),
        "baseline_4w_warm_p50_sec": baseline_p50,
        "timing": {
            "runs": len(times),
            "times_sec": times,
            "p50_sec": p50,
            "min_sec": min(times),
            "max_sec": max(times),
            "overhead_vs_4w_warm_pct": round((p50 - baseline_p50) / baseline_p50 * 100.0, 1),
            "worker_seconds": round(p50 * 4, 3),
        },
        "checksum": expected_checksum,
        "all_checksums_match": all_match,
        "all_shuffle_triggers_verified": all_triggered,
        "run_details": all_details,
    }

    log_path = OUT_DIR / "fault_recovery.log"
    json_path = OUT_DIR / "results.json"
    log_path.write_text("\n".join(all_logs) + "\n", encoding="utf-8")
    json_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    print("\n=== Fault-Tolerance Summary ===", flush=True)
    print(json.dumps(summary["timing"], indent=2), flush=True)
    print(f"all_checksums_match={all_match}, all_shuffle_triggers_verified={all_triggered}", flush=True)


if __name__ == "__main__":
    main()

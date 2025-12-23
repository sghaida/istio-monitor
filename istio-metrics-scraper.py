import argparse
import csv
import datetime as dt
import fnmatch
import os
import re
import socket
import subprocess
import sys
import time
from typing import Dict, List, Tuple, Iterable

import requests
from concurrent.futures import ThreadPoolExecutor, as_completed

# Default pod filter (service-oneview-api.*public-api)
DEFAULT_REGEX = r".*service-oneview-api.*public-api.*"

# ---- Metric presets ----
PRESETS = {
    # Previous lightweight set + denominators
    "basic": [
        "upstream_cx_connect_fail",
        "upstream_cx_total",
        "upstream_rq_timeout",
        "upstream_rq_503",
        "upstream_rq_total",
        "upstream_rq_2xx",
        "upstream_cx_overflow",
        "rx_reset",
        "tx_reset",
    ],
    # Deep-dive for timeouts/retries
    "timeouts": [
        "upstream_cx_connect_fail",
        "upstream_cx_connect_timeout",
        "upstream_cx_total",
        "upstream_cx_overflow",
        "upstream_cx_pool_overflow",
        "upstream_cx_destroy_with_active_rq",
        "upstream_rq_timeout",
        "upstream_rq_per_try_timeout",
        "upstream_rq_retry",
        "upstream_rq_retry_success",
        "upstream_rq_retry_overflow",
        "upstream_rq_retry_limit_exceeded",
        "upstream_rq_pending_overflow",
        "upstream_rq_503",
        "upstream_rq_5xx",
        "upstream_rq_total",
        "upstream_rq_completed",
        "upstream_rq_2xx",
        "upstream_rq_cancelled",
        "upstream_rq_active",
        "rx_reset",
        "tx_reset",
        "http2.rx_reset",
        "http2.tx_reset",
        "ssl.handshake",
        "ssl.connection_error",
    ],
    # New: Istio control-plane and core data-plane health
    "istio-health": [
        # Control plane / xDS
        "cluster_manager.cds.update_attempt",
        "cluster_manager.cds.update_success",
        "cluster_manager.cds.update_failure",
        "cluster_manager.active_clusters",
        "cluster_manager.warming_clusters",
        "listener_manager.lds.update_attempt",
        "listener_manager.lds.update_success",
        "listener_manager.lds.update_failure",
        "listener_manager.total_listeners_active",
        "server.live",
        "server.uptime",

        # Data-plane connectivity/request health (aggregated)
        "upstream_cx_connect_fail",
        "upstream_cx_connect_timeout",
        "upstream_cx_total",
        "upstream_cx_overflow",
        "upstream_cx_pool_overflow",
        "upstream_cx_destroy_with_active_rq",
        "upstream_cx_protocol_error",
        "upstream_rq_total",
        "upstream_rq_2xx",
        "upstream_rq_5xx",
        "upstream_rq_503",
        "upstream_rq_timeout",
        "http2.rx_reset",
        "http2.tx_reset",
        "ssl.connection_error",
        # If app owns retries, these should be ~0:
        "upstream_rq_retry",
        "upstream_rq_retry_success",
    ],
}

def log(msg: str):
    print(msg, file=sys.stderr)

def get_pods(namespace: str, regex_pattern: str) -> List[str]:
    try:
        out = subprocess.check_output(
            ["kubectl", "get", "pods", "-n", namespace, "-o", "name"],
            text=True,
            stderr=subprocess.PIPE
        )
    except subprocess.CalledProcessError as e:
        log(f"Error getting pods from namespace '{namespace}': {e.stderr.strip()}")
        return []
    pods = [line.replace("pod/", "").strip() for line in out.splitlines() if line.strip()]
    pat = re.compile(regex_pattern)
    return [p for p in pods if pat.match(p)]

def find_free_port() -> int:
    s = socket.socket()
    s.bind(("", 0))
    port = s.getsockname()[1]
    s.close()
    return port

def start_port_forward(namespace: str, pod: str, local_port: int) -> subprocess.Popen:
    return subprocess.Popen(
        ["kubectl", "port-forward", f"-n={namespace}", pod, f"{local_port}:15000"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE
    )

def fetch_stats(local_port: int, max_wait: float = 5.0) -> str:
    url = f"http://127.0.0.1:{local_port}/stats"
    deadline = time.time() + max_wait
    last_err = None
    while time.time() < deadline:
        try:
            r = requests.get(url, timeout=2.0)
            r.raise_for_status()
            return r.text
        except requests.exceptions.RequestException as e:
            last_err = e
            time.sleep(0.3)
    raise RuntimeError(f"Failed to fetch stats: {last_err}")

def parse_stats_lines(stats_text: str) -> Dict[str, int]:
    """Parse 'name: value' lines; keep only integer counters/gauges."""
    out: Dict[str, int] = {}
    for raw in stats_text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if ":" not in line:
            continue
        key, rest = line.split(":", 1)
        key = key.strip()
        val = rest.strip().split()[0]
        try:
            out[key] = int(val)
        except ValueError:
            # ignore histograms/text stats
            continue
    return out

def match_with_wildcard(key: str, pattern: str) -> bool:
    """Wildcard match using fnmatch; patterns like 'cluster.*public-api*.*upstream_cx_connect_fail'."""
    return fnmatch.fnmatchcase(key, pattern)

def extract_metric(stats: Dict[str, int], metric: str) -> int:
    """
    Metric resolution priority:
      1) If pattern contains '*' or '?', wildcard match (sum matches)
      2) Exact key
      3) Aggregate by suffix (keys ending with f".{metric}" or token match)
    """
    # 1) Wildcard pattern
    if ("*" in metric) or ("?" in metric):
        total = 0
        for k, v in stats.items():
            if match_with_wildcard(k, metric):
                total += v
        return total

    # 2) Exact key
    if metric in stats:
        return stats[metric]

    # 3) Aggregate resets and suffixes
    if metric in ("rx_reset", "tx_reset") or metric.endswith(".rx_reset") or metric.endswith(".tx_reset"):
        suffix = metric if metric.startswith("http2") else f".{metric}"
        total = 0
        for k, v in stats.items():
            if k.endswith(suffix) or re.search(rf"(^|[.]){re.escape(metric)}$", k):
                total += v
        return total

    total = 0
    for k, v in stats.items():
        if k == metric or k.endswith(f".{metric}") or re.search(rf"(^|[.]){re.escape(metric)}($|[.])", k):
            total += v
    return total

def scrape_pod_once(namespace: str, pod: str, metrics: List[str]) -> Tuple[str, Dict[str, str]]:
    local_port = find_free_port()
    pf = start_port_forward(namespace, pod, local_port)
    values: Dict[str, str] = {}
    try:
        stats_text = fetch_stats(local_port)
        parsed = parse_stats_lines(stats_text)
        if not parsed:
            raise RuntimeError("Parsed 0 stats keys (is admin 15000 available?)")
        for m in metrics:
            try:
                val = extract_metric(parsed, m)
                values[m] = str(val)
            except Exception as e:
                values[m] = f"ERR:{e}"
    except Exception as e:
        for m in metrics:
            values[m] = f"ERR:{e}"
    finally:
        pf.terminate()
        try:
            pf.wait(timeout=2)
        except subprocess.TimeoutExpired:
            pf.kill()
    return pod, values

def scrape_pods_parallel(namespace: str, pods: Iterable[str], metrics: List[str], max_workers: int) -> List[Tuple[str, Dict[str, str]]]:
    results: List[Tuple[str, Dict[str, str]]] = []
    if not pods:
        return results
    with ThreadPoolExecutor(max_workers=max_workers) as exe:
        future_map = {exe.submit(scrape_pod_once, namespace, pod, metrics): pod for pod in pods}
        for fut in as_completed(future_map):
            pod = future_map[fut]
            try:
                results.append(fut.result())
            except Exception as e:
                err_vals = {m: f"ERR:{e}" for m in metrics}
                results.append((pod, err_vals))
    results.sort(key=lambda x: x[0])
    return results

def safe_filename(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]+", "_", name)

def append_row_per_pod(outdir: str, ts: str, pod: str, metrics: List[str], values: Dict[str, str]) -> None:
    os.makedirs(outdir, exist_ok=True)
    path = os.path.join(outdir, f"{safe_filename(pod)}.csv")
    file_exists = os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.writer(f)
        if not file_exists:
            w.writerow(["timestamp", "pod"] + metrics)
        w.writerow([ts, pod] + [values.get(m, "NA") for m in metrics])

# ------- SUMMARY (totals + deltas + top Δ + optional rates) -------

def to_int_or_none(s: str):
    try:
        return int(s)
    except Exception:
        return None

def compute_summary(results: List[Tuple[str, Dict[str, str]]],
                    metrics: List[str],
                    prev: Dict[str, Dict[str, int]]):
    totals: Dict[str, int] = {m: 0 for m in metrics}
    deltas: Dict[str, int] = {m: 0 for m in metrics}
    per_metric_deltas: Dict[str, List[Tuple[str, int]]] = {m: [] for m in metrics}
    err_rows = 0

    for pod, vals in results:
        any_err = any((v is None) or (isinstance(v, str) and (v.startswith("ERR") or v == "NA"))
                      for v in vals.values())
        if any_err:
            err_rows += 1

        if pod not in prev:
            prev[pod] = {}

        for m in metrics:
            curr_v = to_int_or_none(vals.get(m, ""))
            if curr_v is None:
                continue
            totals[m] += curr_v
            prev_v = prev[pod].get(m)
            if prev_v is not None:
                d = curr_v - prev_v
                if d < 0:
                    d = curr_v  # counter reset
                deltas[m] += d
                per_metric_deltas[m].append((pod, d))
            prev[pod][m] = curr_v

    top = {m: sorted(per_metric_deltas[m], key=lambda x: x[1], reverse=True)[:3] for m in metrics}
    return totals, deltas, top, err_rows

def compute_rates(deltas: Dict[str, int]) -> Dict[str, str]:
    def pct(n, d):
        if d and d > 0:
            return f"{(n * 100.0) / d:.1f}%"
        return "n/a"

    # Conn failure
    cx_fail = deltas.get("upstream_cx_connect_fail", 0) + deltas.get("upstream_cx_connect_timeout", 0)
    cx_ok = deltas.get("upstream_cx_total", 0)
    cx_den = cx_ok + cx_fail
    conn_failure_rate = pct(cx_fail, cx_den)

    # Requests
    rq_total = deltas.get("upstream_rq_total", 0) or deltas.get("upstream_rq_completed", 0)
    rq_2xx = deltas.get("upstream_rq_2xx", 0)
    rq_timeout = deltas.get("upstream_rq_timeout", 0)
    rq_503 = deltas.get("upstream_rq_503", 0)
    rq_5xx = deltas.get("upstream_rq_5xx", 0)
    rq_success_rate = pct(rq_2xx, rq_total)
    rq_timeout_rate = pct(rq_timeout, rq_total)
    rq_503_rate = pct(rq_503, rq_total)
    rq_5xx_rate = pct(rq_5xx, rq_total)

    # Retries (should be ~0 when app owns retries)
    rq_retry = deltas.get("upstream_rq_retry", 0)
    rq_retry_success = deltas.get("upstream_rq_retry_success", 0)
    retry_success_rate = pct(rq_retry_success, rq_retry)

    # xDS failure rates
    cds_attempt = deltas.get("cluster_manager.cds.update_attempt", 0)
    cds_fail = deltas.get("cluster_manager.cds.update_failure", 0)
    lds_attempt = deltas.get("listener_manager.lds.update_attempt", 0)
    lds_fail = deltas.get("listener_manager.lds.update_failure", 0)
    cds_fail_rate = pct(cds_fail, cds_attempt)
    lds_fail_rate = pct(lds_fail, lds_attempt)

    return {
        "conn_failure_rate": conn_failure_rate,
        "rq_success_rate": rq_success_rate,
        "rq_timeout_rate": rq_timeout_rate,
        "rq_503_rate": rq_503_rate,
        "rq_5xx_rate": rq_5xx_rate,
        "retry_success_rate": retry_success_rate,
        "cds_fail_rate": cds_fail_rate,
        "lds_fail_rate": lds_fail_rate,
    }

def print_summary(ts: str,
                  elapsed_s: int,
                  pods_count: int,
                  totals: Dict[str, int],
                  deltas: Dict[str, int],
                  top: Dict[str, List[Tuple[str, int]]],
                  show_rates: bool):
    lines = []
    lines.append(f"[SUMMARY {ts}] pods={pods_count} elapsed={elapsed_s}s")
    if show_rates:
        rates = compute_rates(deltas)
        lines.append("  RATES (Δ window): "
                     f"conn_fail={rates['conn_failure_rate']} | rq_success={rates['rq_success_rate']} | "
                     f"rq_timeout={rates['rq_timeout_rate']} | rq_503={rates['rq_503_rate']} | rq_5xx={rates['rq_5xx_rate']} | "
                     f"retry_success={rates['retry_success_rate']} | cds_fail={rates['cds_fail_rate']} | lds_fail={rates['lds_fail_rate']}")
    for m in totals.keys():
        t = totals[m]
        d = deltas[m]
        tops = ", ".join([f"{pod} +{delta}" for pod, delta in top[m] if delta > 0]) or "-"
        lines.append(f"  {m}: total={t} Δ+{d} | top Δ: {tops}")
    log("\n".join(lines))

# ------------------------------ MAIN ------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Scrape Envoy /stats and write CSV (parallel, continuous). Use wildcards in metric names."
    )
    parser.add_argument("--namespace", "-n", required=True, help="Kubernetes namespace")
    parser.add_argument("--regex", "-r", default=DEFAULT_REGEX, help=f"Regex to match pod names (default: {DEFAULT_REGEX})")
    parser.add_argument("--metrics", "-m", nargs="+", help="Explicit metrics to scrape (supports wildcards; overrides preset)")
    parser.add_argument("--preset", choices=list(PRESETS.keys()), default="istio-health", help="Metric preset (default: istio-health)")
    parser.add_argument("--interval", "-i", type=int, default=300, help="Fetch frequency in seconds (default: 300). Runs until terminated.")
    parser.add_argument("--output", "-o", default="", help="CSV file for ALL pods (stdout if empty). Ignored if --outdir is set.")
    parser.add_argument("--outdir", "-d", default="", help="Directory for per-pod CSV files (one file per pod). If set, overrides --output.")
    parser.add_argument("--workers", "-w", type=int, default=8, help="Max parallel workers (default: 8)")
    parser.add_argument("--summary-rates", action="store_true", help="Include percentage rates in summary (Δ since last scrape).")
    args = parser.parse_args()

    metrics = args.metrics if args.metrics else PRESETS[args.preset]
    header = ["timestamp", "pod"] + metrics

    per_pod_mode = bool(args.outdir)
    if not per_pod_mode:
        if args.output:
            f = open(args.output, "a", newline="")
            writer = csv.writer(f)
            if f.tell() == 0:
                writer.writerow(header)
        else:
            writer = csv.writer(sys.stdout)
            writer.writerow(header)

    prev_values: Dict[str, Dict[str, int]] = {}
    last_round_start = time.time()

    try:
        while True:
            round_start = time.time()
            ts = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            pods = get_pods(args.namespace, args.regex)
            if not pods:
                log(f"[WARN {ts}] No pods matched regex; regex={args.regex}")
            results = scrape_pods_parallel(args.namespace, pods, metrics, args.workers)

            if per_pod_mode:
                for pod_name, values in results:
                    append_row_per_pod(args.outdir, ts, pod_name, metrics, values)
            else:
                for pod_name, values in results:
                    row = [ts, pod_name] + [values.get(m, "NA") for m in metrics]
                    writer.writerow(row)
                if args.output:
                    f.flush()

            totals, deltas, top, err_rows = compute_summary(results, metrics, prev_values)
            elapsed = int(round(time.time() - last_round_start))
            print_summary(ts, elapsed, len(pods), totals, deltas, top, args.summary_rates)
            last_round_start = round_start

            elapsed_for_round = time.time() - round_start
            sleep_duration = args.interval - elapsed_for_round
            if sleep_duration > 0:
                time.sleep(sleep_duration)
    except KeyboardInterrupt:
        log("Terminated by user (Ctrl-C).")
    finally:
        if not per_pod_mode and args.output:
            f.close()

if __name__ == "__main__":
    main()
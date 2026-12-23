#!/usr/bin/env python3
"""Run the lock-manager benchmark with real client connections.

For every (mode, client-count, repetition) a FRESH lock_server is started
(--log-level error, so terminal/file logging does not distort timings) and
bin/lock_bench opens one TCP connection per simulated client.

Outputs (all real measurements, nothing is synthesised):
    results/benchmark_summary.csv   one row per mode/clients/run/metric
    results/benchmark_raw.csv       every individual latency sample (run 1)
    results/benchmark_environment.txt

Usage:
    python3 scripts/run_benchmark.py            # full run (about 1 minute)
    python3 scripts/run_benchmark.py --quick    # smaller run for a live demo; writes to
                                                # results/quick/ so the full results are kept
"""

import argparse
import csv
import datetime
import io
import platform
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BIN = ROOT / "bin"
RESULTS = ROOT / "results"


def start_server():
    proc = subprocess.Popen([str(BIN / "lock_server"), "--port", "0", "--log-level", "error"],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    line = proc.stdout.readline()
    m = re.search(r"listening on \S+:(\d+)", line)
    if not m:
        proc.kill()
        sys.exit(f"server did not start: {line!r}")
    return proc, int(m.group(1))


def stop_server(proc):
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()


def run_bench(mode, clients, ops, raw_path=None):
    proc, port = start_server()
    try:
        cmd = [str(BIN / "lock_bench"), "--port", str(port), "--mode", mode,
               "--clients", str(clients), "--ops", str(ops)]
        if raw_path:
            cmd += ["--raw", str(raw_path)]
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    finally:
        stop_server(proc)
    if out.returncode != 0:
        print(f"  !! lock_bench failed ({mode}, {clients}): {out.stderr.strip()}")
    header = ("mode,clients,metric,samples,errors,wall_s,throughput_ops_s,mean_us,median_us,"
              "p95_us,p99_us,min_us,max_us")
    return list(csv.DictReader(io.StringIO(header + "\n" + out.stdout)))


def environment():
    def sh(cmd):
        try:
            return subprocess.run(cmd, shell=True, capture_output=True, text=True).stdout.strip()
        except OSError:
            return "?"
    cpu = sh("lscpu | grep 'Model name' | sed 's/Model name:\\s*//'")
    memory = sh("free -h | awk '/Mem:/ {print $2}'")
    return "\n".join([
        f"date: {datetime.datetime.now().isoformat(timespec='seconds')}",
        f"os: {platform.platform()}",
        f"kernel: {platform.release()}",
        f"cpu: {cpu}",
        f"logical cpus: {sh('nproc')}",
        f"memory: {memory}",
        f"compiler: {sh('g++ --version | head -1')}",
        f"python: {platform.python_version()}",
        "network: loopback (127.0.0.1); server and clients on the same machine",
        "server flags: --log-level error (no per-request logging)",
    ])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--clients", default="1,2,4,8,16", help="comma-separated client counts")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--quick", action="store_true", help="fewer operations and one repetition")
    ap.add_argument("--out-dir", default=None, help="output directory (default results/, or results/quick/ with --quick)")
    args = ap.parse_args()
    out = Path(args.out_dir) if args.out_dir else (RESULTS / "quick" if args.quick else RESULTS)

    for exe in ("lock_server", "lock_bench"):
        if not (BIN / exe).exists():
            sys.exit(f"missing bin/{exe}; run 'make' first")
    counts = [int(c) for c in args.clients.split(",")]
    repeats = 1 if args.quick else args.repeats
    ops = {"ping": 2000, "uncontended": 2000, "contended": 500, "deadlock": 500}
    if args.quick:
        ops = {k: max(100, v // 5) for k, v in ops.items()}

    out.mkdir(parents=True, exist_ok=True)
    raw_path = out / "benchmark_raw.csv"
    raw_path.write_text("mode,clients,client,op,metric,latency_us\n")
    rows = []
    plan = [(m, n) for m in ("ping", "uncontended", "contended") for n in counts] + [("deadlock", 2)]
    for run in range(1, repeats + 1):
        for mode, n in plan:
            result = run_bench(mode, n, ops[mode], raw_path if run == 1 else None)
            for r in result:
                r["run"] = run
                r["ops_per_client"] = ops[mode]
                rows.append(r)
                if r["metric"] in ("acquire", "ping_rtt", "deadlock_resolution"):
                    print(f"run {run}  {mode:<11} clients={n:<3} {r['metric']:<20} "
                          f"samples={r['samples']:<6} errors={r['errors']}  "
                          f"mean={float(r['mean_us']):8.1f}us  p50={float(r['median_us']):8.1f}us  "
                          f"p95={float(r['p95_us']):8.1f}us  throughput={float(r['throughput_ops_s']):9.0f}/s",
                          flush=True)

    fields = ["run", "mode", "clients", "ops_per_client", "metric", "samples", "errors", "wall_s",
              "throughput_ops_s", "mean_us", "median_us", "p95_us", "p99_us", "min_us", "max_us"]
    with open(out / "benchmark_summary.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    (out / "benchmark_environment.txt").write_text(environment() + "\n")
    errors = sum(int(r["errors"]) for r in rows)
    print(f"\nwrote {out}/benchmark_summary.csv ({len(rows)} rows), benchmark_raw.csv, "
          f"benchmark_environment.txt; total client errors: {errors}")
    if out == RESULTS:
        print("next: python3 scripts/plot_results.py")


if __name__ == "__main__":
    main()

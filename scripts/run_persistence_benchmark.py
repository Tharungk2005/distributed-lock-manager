#!/usr/bin/env python3
"""Measure what crash recovery costs.

1. Throughput/latency of LOCK+UNLOCK with three server configurations:
     memory   no --state-dir (the original server)
     journal  --state-dir       (each grant/release is one write() to the journal)
     fsync    --state-dir --fsync (each record is also fdatasync'ed to the disk)
   For every (config, mode, clients, repetition) a FRESH lock_server is started
   with --log-level error and driven by bin/lock_bench.

2. Recovery time: one client takes N locks, the server is killed with SIGKILL,
   and a new server is started on the same --state-dir. We report the time
   from starting the new process until it prints its "listening" line (after
   replaying the journal and writing the snapshot), the time of the RESUME
   that takes the N locks back, and check that all N locks were recovered.

All numbers are real measurements on this machine. The journal lives in a
temporary directory (/tmp, ext4 inside WSL2 on the test machine).

Outputs:
    results/persistence_benchmark.csv
    results/persistence_recovery.csv
    results/persistence_benchmark.md
    results/persistence_overhead.png   (if matplotlib is installed)

Usage:
    python3 scripts/run_persistence_benchmark.py            # about 1 minute
    python3 scripts/run_persistence_benchmark.py --quick
    python3 scripts/run_persistence_benchmark.py --plot-only   # redraw the graph only
"""

import argparse
import csv
import io
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BIN = ROOT / "bin"
RESULTS = ROOT / "results"
CONFIGS = {"memory": [], "journal": ["--state-dir"], "fsync": ["--state-dir", "--fsync"]}


def start_server(config, state_dir, extra=()):
    cmd = [str(BIN / "lock_server"), "--port", "0", "--log-level", "error", *extra]
    for flag in CONFIGS[config]:
        cmd += [flag, str(state_dir)] if flag == "--state-dir" else [flag]
    t0 = time.perf_counter()
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    line = proc.stdout.readline()
    ready = time.perf_counter() - t0
    m = re.search(r"listening on \S+:(\d+)", line)
    if not m:
        proc.kill()
        sys.exit(f"server did not start: {line!r}")
    return proc, int(m.group(1)), ready


def stop(proc, sig=signal.SIGTERM):
    proc.send_signal(sig)
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def bench(config, mode, clients, ops):
    state = Path(tempfile.mkdtemp(prefix="dlm_bench_"))
    proc, port, _ = start_server(config, state / "state")
    try:
        out = subprocess.run([str(BIN / "lock_bench"), "--port", str(port), "--mode", mode,
                              "--clients", str(clients), "--ops", str(ops)],
                             capture_output=True, text=True, timeout=300)
    finally:
        stop(proc)
        shutil.rmtree(state, ignore_errors=True)
    header = ("mode,clients,metric,samples,errors,wall_s,throughput_ops_s,mean_us,median_us,"
              "p95_us,p99_us,min_us,max_us")
    rows = list(csv.DictReader(io.StringIO(header + "\n" + out.stdout)))
    return [r for r in rows if r["metric"] == "acquire"]


def read_reply(sock, buf):
    while b"\n" not in buf[0]:
        chunk = sock.recv(65536)
        if not chunk:
            raise ConnectionError("closed")
        buf[0] += chunk
    line, buf[0] = buf[0].split(b"\n", 1)
    return line.decode()


def recovery(n_locks):
    """Hold n_locks, SIGKILL the server, time the restart. Returns a dict."""
    state = Path(tempfile.mkdtemp(prefix="dlm_recovery_")) / "state"
    proc, port, _ = start_server("journal", state)
    sock = socket.create_connection(("127.0.0.1", port))
    buf = [b""]
    welcome = read_reply(sock, buf)
    session = re.search(r"session=(\w+)", welcome).group(1)
    batch = 500  # pipeline requests: much faster than one round trip each
    for start in range(0, n_locks, batch):
        names = range(start, min(n_locks, start + batch))
        sock.sendall("".join(f"LOCK res{i}\n" for i in names).encode())
        for _ in names:
            reply = read_reply(sock, buf)
            if not reply.startswith("OK GRANTED"):
                sys.exit(f"unexpected reply {reply!r}")
    stop(proc, signal.SIGKILL)
    sock.close()
    journal_bytes = (state / "dlm.journal").stat().st_size

    proc, port, ready = start_server("journal", state)
    try:
        sock = socket.create_connection(("127.0.0.1", port))
        buf = [b""]
        read_reply(sock, buf)
        t0 = time.perf_counter()
        sock.sendall(f"RESUME {session}\n".encode())
        reply = read_reply(sock, buf)
        resume_s = time.perf_counter() - t0
        count = int(re.search(r"count=(\d+)", reply).group(1))
        sock.close()
    finally:
        stop(proc)
        shutil.rmtree(state.parent, ignore_errors=True)
    return {"locks": n_locks, "journal_bytes": journal_bytes, "restart_ready_ms": ready * 1000,
            "resume_ms": resume_s * 1000, "recovered": count}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--plot-only", action="store_true", help="redraw the graph from results/persistence_benchmark.csv")
    args = ap.parse_args()
    if args.plot_only:
        with open(RESULTS / "persistence_benchmark.csv", newline="") as f:
            saved = list(csv.DictReader(f))
        plot(saved, sorted({int(r["clients"]) for r in saved}))
        return
    for exe in ("lock_server", "lock_bench"):
        if not (BIN / exe).exists():
            sys.exit(f"missing bin/{exe}; run 'make' first")
    repeats = 1 if args.quick else 3
    counts = [1, 4, 16]
    ops = {"uncontended": 400 if args.quick else 2000, "contended": 100 if args.quick else 500}
    sizes = [100, 1000] if args.quick else [100, 1000, 10000, 50000]

    rows = []
    for run in range(1, repeats + 1):
        for mode in ("uncontended", "contended"):
            for n in counts:
                for config in CONFIGS:
                    # fdatasync costs milliseconds: fewer operations keep the run short.
                    count = ops[mode] if config != "fsync" else max(50, ops[mode] // 10)
                    for r in bench(config, mode, n, count):
                        r.update(run=run, config=config)
                        rows.append(r)
                        print(f"run {run} {config:<8} {mode:<11} clients={n:<3} errors={r['errors']} "
                              f"p50={float(r['median_us']):8.1f}us  throughput={float(r['throughput_ops_s']):9.0f}/s",
                              flush=True)
    RESULTS.mkdir(exist_ok=True)
    fields = ["run", "config", "mode", "clients", "samples", "errors", "throughput_ops_s",
              "mean_us", "median_us", "p95_us", "p99_us"]
    with open(RESULTS / "persistence_benchmark.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)

    rec = []
    for n in sizes:
        r = recovery(n)
        rec.append(r)
        print(f"recovery: {n:>6} locks, journal {r['journal_bytes']:>8} B, restart ready in "
              f"{r['restart_ready_ms']:7.1f} ms, RESUME {r['resume_ms']:6.1f} ms, recovered {r['recovered']}",
              flush=True)
        if r["recovered"] != n:
            sys.exit(f"only {r['recovered']} of {n} locks recovered")
    with open(RESULTS / "persistence_recovery.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rec[0]))
        w.writeheader()
        w.writerows(rec)

    # Median over repetitions.
    def med(config, mode, n, key):
        vals = [float(r[key]) for r in rows
                if r["config"] == config and r["mode"] == mode and int(r["clients"]) == n]
        return statistics.median(vals)

    lines = ["# Crash-recovery cost (generated by scripts/run_persistence_benchmark.py)", "",
             f"Median of {repeats} run(s); acquire latency of LOCK (+UNLOCK) on loopback; "
             "journal in /tmp (ext4 in WSL2). The fsync configuration runs 1/10 of the operations "
             "(each fdatasync takes milliseconds); throughput is per operation, so it is comparable.", "",
             "| Mode | Clients | Config | Throughput (ops/s) | Median latency (µs) | p95 (µs) |",
             "|---|---|---|---|---|---|"]
    for mode in ("uncontended", "contended"):
        for n in counts:
            for config in CONFIGS:
                lines.append(f"| {mode} | {n} | {config} | {med(config, mode, n, 'throughput_ops_s'):,.0f} | "
                             f"{med(config, mode, n, 'median_us'):.1f} | {med(config, mode, n, 'p95_us'):.1f} |")
    lines += ["", "## Recovery after SIGKILL", "",
              "| Locks held at the crash | Journal size (bytes) | Restart until listening, incl. replay + snapshot (ms) | RESUME reply (ms) | Locks recovered |",
              "|---|---|---|---|---|"]
    for r in rec:
        lines.append(f"| {r['locks']:,} | {r['journal_bytes']:,} | {r['restart_ready_ms']:.1f} | "
                     f"{r['resume_ms']:.1f} | {r['recovered']:,} |")
    (RESULTS / "persistence_benchmark.md").write_text("\n".join(lines) + "\n")
    print(f"\nwrote results/persistence_benchmark.md, .csv and persistence_recovery.csv")

    plot(rows, counts)


def plot(rows, counts):
    """Bar chart of the median throughput per configuration (also: --plot-only)."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib not installed: graph skipped")
        return

    def med(config, mode, n):
        return statistics.median(float(r["throughput_ops_s"]) for r in rows
                                 if r["config"] == config and r["mode"] == mode and int(r["clients"]) == n)

    fig, axes = plt.subplots(1, 2, figsize=(10, 4))
    colors = {"memory": "#1f6f8b", "journal": "#e0a100", "fsync": "#c0392b"}
    names = {"memory": "no journal", "journal": "journal", "fsync": "journal + fsync"}
    for ax, mode in zip(axes, ("uncontended", "contended")):
        width = 0.27
        for i, config in enumerate(CONFIGS):
            xs = [j + (i - 1) * width for j in range(len(counts))]
            values = [med(config, mode, n) for n in counts]
            ax.bar(xs, values, width, label=names[config], color=colors[config])
            if config == "fsync":  # far too small to see: print the value instead
                for x, v in zip(xs, values):
                    ax.annotate(f"{v:.0f}/s", (x, v), xytext=(0, 3), textcoords="offset points",
                                ha="center", va="bottom", fontsize=8, color=colors[config])
        ax.set_xticks(range(len(counts)), [str(n) for n in counts])
        ax.set_xlabel("clients")
        ax.set_ylabel("lock acquisitions per second")
        ax.set_title(f"{mode} LOCK/UNLOCK")
        ax.grid(axis="y", alpha=0.3)
    axes[0].legend(title="server")
    fig.suptitle("Cost of the crash-recovery journal (median of runs)")
    fig.tight_layout()
    fig.savefig(RESULTS / "persistence_overhead.png", dpi=150)
    print("wrote results/persistence_overhead.png")


if __name__ == "__main__":
    main()

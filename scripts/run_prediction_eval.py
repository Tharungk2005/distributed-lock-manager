#!/usr/bin/env python3
"""Evaluate deadlock prediction (lock-order learning) against detection only.

The same random workload is run against a fresh lock_server in each mode:
    off      detection + recovery only (the classic approach)
    warn     + lock-order learning, warnings only
    prevent  + requests that contradict a learned order are refused

Workload: N clients, K locks. In every round a client picks 2 random locks in a
random order, LOCKs both (waiting if needed), holds them for a moment, and
releases them. If its request is aborted as a deadlock victim it releases
everything, backs off and retries. If it is refused (prevent mode) it releases
everything and retries in the opposite order (the order the server learned).

Measured (real runs, nothing synthesised):
    deadlocks detected, requests aborted, warnings, refusals, rounds/s, and in
    warn mode how long before the FIRST real deadlock the FIRST warning came.

Outputs: results/prediction_eval.csv, results/prediction_eval.md,
         results/prediction_eval.png (if matplotlib is installed)

Usage: python3 scripts/run_prediction_eval.py [--quick]
"""

import argparse
import csv
import datetime
import random
import re
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BIN = ROOT / "bin"
RESULTS = ROOT / "results"
MODES = ["off", "warn", "prevent"]


class Conn:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""
        self.events = []
        self.line()  # EVENT WELCOME

    def line(self):
        while b"\n" not in self.buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("closed")
            self.buf += chunk
        l, self.buf = self.buf.split(b"\n", 1)
        return l.decode()

    def cmd(self, text):
        self.sock.sendall((text + "\n").encode())
        while True:
            l = self.line()
            if l.startswith("EVENT "):
                self.events.append(l)
                continue
            m = re.match(r"OK STATUS (\d+)$", l)
            if m:
                return "\n".join([l] + [self.line() for _ in range(int(m.group(1)))])
            return l

    def event(self, prefixes):
        while True:
            for i, e in enumerate(self.events):
                if e.startswith(prefixes):
                    return self.events.pop(i)
            self.events.append(self.line())


def run(mode, clients, locks, rounds, seed, hold_s):
    log = Path(tempfile.mkdtemp(prefix="dlm_pred_")) / "server.log"
    # Output goes to a file: an unread pipe would fill up and block the server.
    proc = subprocess.Popen([str(BIN / "lock_server"), "--port", "0", "--deadlock-prediction", mode],
                            stdout=open(log, "w"), stderr=subprocess.STDOUT)
    port = None
    for _ in range(500):
        m = re.search(r"listening on \S+:(\d+)", log.read_text(errors="replace"))
        if m:
            port = int(m.group(1))
            break
        time.sleep(0.01)
    if port is None:
        sys.exit("server did not start")
    names = [f"L{i}" for i in range(locks)]
    errors = []

    def worker(idx):
        try:
            c = Conn(port)
            rng = random.Random(seed * 100 + idx)
            for _ in range(rounds):
                pair = rng.sample(names, 2)
                while True:
                    got, retry = [], False
                    for r in pair:
                        reply = c.cmd(f"LOCK {r}")
                        if reply.startswith("ERR ORDER_VIOLATION"):
                            pair.reverse()       # follow the learned order
                            retry = True
                            break
                        if reply.startswith("OK QUEUED"):
                            ev = c.event(("EVENT GRANTED", "EVENT ABORTED"))
                            if ev.startswith("EVENT ABORTED"):
                                retry = True
                                break
                        elif not reply.startswith("OK GRANTED"):
                            raise RuntimeError(reply)
                        got.append(r)
                    if not retry:
                        time.sleep(hold_s)       # the "critical section"
                    c.cmd("UNLOCKALL")
                    if not retry:
                        break
                    time.sleep(rng.uniform(0.0005, 0.003))  # back off before retrying
            c.sock.close()
        except Exception as e:  # noqa: BLE001
            errors.append(repr(e))

    t0 = time.perf_counter()
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(clients)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    wall = time.perf_counter() - t0
    status = Conn(port).cmd("STATUS")
    proc.terminate()
    proc.wait(timeout=10)
    if errors:
        sys.exit(f"{mode}: client errors {errors[:3]}")
    kv = lambda prefix: dict(p.split("=", 1) for p in next(l for l in status.splitlines() if l.startswith(prefix)).split() if "=" in p)
    srv, pred = kv("server "), kv("prediction ")

    def first(pattern):
        for line in log.read_text(errors="replace").splitlines():
            if pattern in line:
                return datetime.datetime.strptime(line[:23], "%Y-%m-%d %H:%M:%S.%f")
        return None
    w, d = first("POTENTIAL DEADLOCK predicted"), first("DEADLOCK detected")
    lead_ms = (d - w).total_seconds() * 1000 if (w and d) else None
    return {"mode": mode, "seed": seed, "clients": clients, "locks": locks, "rounds": clients * rounds,
            "wall_s": round(wall, 3), "rounds_per_s": round(clients * rounds / wall, 1),
            "deadlocks": int(srv["deadlocks_detected"]), "aborted": int(srv["requests_aborted"]),
            "warnings": int(pred["potential_deadlocks"]), "refused": int(pred["refused"]),
            "warning_lead_ms": None if lead_ms is None else round(lead_ms, 1)}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()
    seeds = [1] if args.quick else [1, 2, 3, 4, 5]
    clients, locks, rounds, hold = 6, 4, 25 if args.quick else 60, 0.002
    rows = []
    for seed in seeds:
        for mode in MODES:
            r = run(mode, clients, locks, rounds, seed, hold)
            rows.append(r)
            print(f"seed {seed} {mode:<8} rounds/s={r['rounds_per_s']:7.1f} deadlocks={r['deadlocks']:3} "
                  f"aborted={r['aborted']:3} warnings={r['warnings']:2} refused={r['refused']:3} "
                  f"first-warning lead={r['warning_lead_ms']} ms", flush=True)
    RESULTS.mkdir(exist_ok=True)
    with open(RESULTS / "prediction_eval.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    def med(mode, key):
        vals = [r[key] for r in rows if r["mode"] == mode and r[key] is not None]
        return statistics.median(vals) if vals else None
    leads = [r["warning_lead_ms"] for r in rows if r["mode"] == "warn" and r["warning_lead_ms"] is not None]
    lines = ["# Deadlock prediction vs detection only (generated by scripts/run_prediction_eval.py)", "",
             f"Workload: {clients} clients, {locks} locks, {rounds} rounds per client, 2 random locks per round in random "
             f"order, held {hold * 1000:.0f} ms; {len(seeds)} seeds per mode; fresh server per run; medians shown.", "",
             "| Mode | Rounds/s | Deadlocks detected | Requests aborted (wasted work) | Warnings | Refused (re-ordered) |",
             "|---|---:|---:|---:|---:|---:|"]
    for mode in MODES:
        lines.append(f"| {mode} | {med(mode, 'rounds_per_s'):.1f} | {med(mode, 'deadlocks'):g} | {med(mode, 'aborted'):g} | "
                     f"{med(mode, 'warnings'):g} | {med(mode, 'refused'):g} |")
    lines += ["", "Per-seed results: `prediction_eval.csv`.", ""]
    if leads:
        lines.append(f"Under this heavy load the first real deadlock follows the first prediction within milliseconds "
                     f"(median gap {statistics.median(leads):.1f} ms, log resolution 1 ms), so warn mode alone cannot "
                     f"help in time; prevent mode is what removes the deadlocks. Experiment 2 shows where warn mode helps.")

    # Experiment 2: low contention, where real deadlocks are rare. Does the
    # prediction find the risk in runs where testing saw no deadlock at all?
    rare = []
    for seed in seeds:
        r = run("warn", 2, 6, 15 if args.quick else 30, seed, 0.0002)
        rare.append(r)
        print(f"rare seed {seed}: deadlocks={r['deadlocks']} warnings={r['warnings']}", flush=True)
    with open(RESULTS / "prediction_eval.csv", "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writerows({**r, "mode": "warn-lowcontention"} for r in rare)
    hidden = sum(1 for r in rare if r["deadlocks"] == 0 and r["warnings"] > 0)
    lines += ["", "## Experiment 2: low contention (deadlocks are rare)", "",
              f"2 clients, 6 locks, {rare[0]['rounds'] // 2} rounds each, locks held 0.2 ms, warn mode, "
              f"{len(rare)} seeds.", "",
              "| Seed | Deadlocks that actually happened | Potential deadlocks predicted |", "|---:|---:|---:|"]
    lines += [f"| {r['seed']} | {r['deadlocks']} | {r['warnings']} |" for r in rare]
    lines += ["", f"**In {hidden} of {len(rare)} runs no deadlock happened at all, yet the server predicted the "
              f"risk.** Detection alone reports nothing for such runs, so the bug would stay hidden."]
    (RESULTS / "prediction_eval.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    colors = ["#1f6f8b", "#e0a100", "#1b8a5a"]
    labels = ["detection only", "prediction: warn", "prediction: prevent"]
    for ax, key, title in ((axes[0], "deadlocks", "Deadlocks that actually happened"),
                           (axes[1], "rounds_per_s", "Throughput (rounds per second)")):
        vals = [med(m, key) for m in MODES]
        bars = ax.bar(labels, vals, color=colors)
        for b, v in zip(bars, vals):
            ax.annotate(f"{v:g}", (b.get_x() + b.get_width() / 2, v), xytext=(0, 3), textcoords="offset points",
                        ha="center", fontsize=9)
        ax.set_title(title)
        ax.grid(axis="y", alpha=0.3)
        ax.tick_params(axis="x", labelsize=9)
    fig.suptitle(f"Deadlock prediction vs detection only ({clients} clients, {locks} locks, median of {len(seeds)} runs)")
    fig.tight_layout()
    fig.savefig(RESULTS / "prediction_eval.png", dpi=150)
    print("wrote results/prediction_eval.png")


if __name__ == "__main__":
    main()

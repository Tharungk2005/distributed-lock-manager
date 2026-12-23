#!/usr/bin/env python3
"""End-to-end test suite for the distributed lock manager.

Every test starts a fresh lock_server process (on a free port chosen by the
OS, with --check-invariants enabled) and talks to it over real TCP sockets,
either with the small Python client below or with the real bin/lock_client
executable. Synchronisation uses the server's replies (OK QUEUED, EVENT
GRANTED, STATUS) instead of blind sleeps; where a *negative* fact must be
shown ("B is NOT granted X"), a short bounded wait is combined with the
server's own STATUS output.

Usage:
    python3 tests/run_tests.py                 # all tests
    python3 tests/run_tests.py -k deadlock     # tests whose name contains "deadlock"
    python3 tests/run_tests.py --bin-dir bin-tsan --timeout-scale 4
"""

import argparse
import datetime
import os
import platform
import queue
import random
import re
import select
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LOG_DIR = ROOT / "results" / "server_test_logs"
TIMEOUT_SCALE = 1.0
BIN_DIR = ROOT / "bin"


class TestFailure(Exception):
    pass


class TestTimeout(Exception):
    pass


class ConnectionClosed(Exception):
    pass


def check(condition, message):
    if not condition:
        raise TestFailure(message)


def t(seconds):
    """Scale a timeout (slow sanitizer builds need longer)."""
    return seconds * TIMEOUT_SCALE


# --------------------------------------------------------------------------
# Server process
# --------------------------------------------------------------------------
class ServerProcess:
    def __init__(self, name, extra_args=(), port=0):
        self.name = name
        self.extra_args = list(extra_args)
        self.port = port
        self.proc = None
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        self.log_path = LOG_DIR / f"{name}.log"

    def start(self, append_log=False):
        cmd = [str(BIN_DIR / "lock_server"), "--port", str(self.port), "--check-invariants"]
        cmd += self.extra_args
        self.log_file = open(self.log_path, "a" if append_log else "w")
        self.log_offset = self.log_path.stat().st_size if append_log else 0
        self.proc = subprocess.Popen(cmd, stdout=self.log_file, stderr=subprocess.STDOUT)
        deadline = time.time() + t(5)
        while time.time() < deadline:
            m = re.search(r"listening on \S+:(\d+)", self.log()[self.log_offset:])
            if m:
                self.port = int(m.group(1))
                return self
            if self.proc.poll() is not None:
                raise TestFailure(f"server exited during startup:\n{self.log()}")
            time.sleep(0.01)
        raise TestFailure("server did not report 'listening' within 5 s")

    def log(self):
        try:
            return self.log_path.read_text(errors="replace")
        except FileNotFoundError:
            return ""

    def wait_log(self, pattern, timeout=5.0):
        deadline = time.time() + t(timeout)
        while time.time() < deadline:
            m = re.search(pattern, self.log())
            if m:
                return m
            time.sleep(0.02)
        raise TestFailure(f"server log never matched /{pattern}/")

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def stop(self, sig=signal.SIGTERM, timeout=5.0):
        """Returns the exit code (None if it had to be killed)."""
        if self.proc is None:
            return None
        if self.proc.poll() is None:
            self.proc.send_signal(sig)
            try:
                self.proc.wait(timeout=t(timeout))
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
                self.log_file.close()
                return None
        self.log_file.close()
        return self.proc.returncode


# --------------------------------------------------------------------------
# Minimal protocol client (one TCP connection = one independent session)
# --------------------------------------------------------------------------
class Client:
    def __init__(self, port, name=None):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=t(5))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""
        self.events = []  # EVENT lines received but not yet consumed
        welcome = self.read_line()
        check(welcome.startswith("EVENT WELCOME client="), f"bad greeting {welcome!r}")
        self.id = int(re.search(r"client=(\d+)", welcome).group(1))
        self.session = re.search(r"session=(\w+)", welcome).group(1)
        self.epoch = int(re.search(r"epoch=(\d+)", welcome).group(1))
        self.name = name
        if name:
            check(self.cmd(f"NAME {name}") == f"OK NAME {name}", "NAME failed")

    def label(self):
        return f"{self.id}({self.name})" if self.name else str(self.id)

    def send_raw(self, data):
        self.sock.sendall(data)

    def read_line(self, timeout=5.0):
        """Next line from the server, or None on timeout."""
        deadline = time.time() + t(timeout)
        while b"\n" not in self.buf:
            remaining = deadline - time.time()
            if remaining <= 0:
                return None
            ready, _, _ = select.select([self.sock], [], [], remaining)
            if not ready:
                return None
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionClosed("server closed the connection")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\n", 1)
        return line.decode()

    def read_reply(self, timeout=5.0):
        """Next non-EVENT line (plus the body of multi-line replies)."""
        while True:
            line = self.read_line(timeout)
            if line is None:
                raise TestFailure(f"client {self.label()}: no reply within {timeout}s")
            if line.startswith("EVENT "):
                self.events.append(line)
                continue
            m = re.match(r"OK (STATUS|HELP) (\d+)$", line)
            if m:
                body = [self.read_line(timeout) for _ in range(int(m.group(2)))]
                return "\n".join([line] + body)
            return line

    def cmd(self, line, timeout=5.0):
        self.send_raw((line + "\n").encode())
        return self.read_reply(timeout)

    def wait_event(self, prefix, timeout=5.0):
        for i, ev in enumerate(self.events):
            if ev.startswith(prefix):
                return self.events.pop(i)
        deadline = time.time() + t(timeout)
        while time.time() < deadline:
            line = self.read_line(max(0.0, deadline - time.time()) / TIMEOUT_SCALE)
            if line is None:
                break
            check(line.startswith("EVENT "), f"unexpected non-event line {line!r}")
            if line.startswith(prefix):
                return line
            self.events.append(line)
        raise TestFailure(f"client {self.label()}: no '{prefix}' event within {timeout}s")

    def no_event(self, prefix, wait=0.3):
        """True if no event with this prefix arrives within `wait` seconds."""
        if any(ev.startswith(prefix) for ev in self.events):
            return False
        deadline = time.time() + wait
        while time.time() < deadline:
            line = self.read_line(max(0.0, deadline - time.time()) / TIMEOUT_SCALE)
            if line is None:
                break
            self.events.append(line)
            if line.startswith(prefix):
                return False
        return True

    def status(self):
        return parse_status(self.cmd("STATUS"))

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def crash(self):
        """Abortive close: the kernel sends RST, like a killed process with unread data."""
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
        self.sock.close()


def parse_status(reply):
    lines = reply.split("\n")
    check(lines[0].startswith("OK STATUS"), f"bad STATUS reply {lines[0]!r}")
    st = {"server": {}, "clients": {}, "locks": {}, "edges": [], "cycle": None}

    def kv(text):
        return dict(p.split("=", 1) for p in text.split() if "=" in p)

    for line in lines[1:]:
        kind, _, rest = line.partition(" ")
        if kind == "server":
            st["server"] = kv(rest)
        elif kind == "client":
            d = kv(rest)
            st["clients"][int(d["id"])] = {
                "name": d["name"],
                "held": set() if d["held"] == "-" else set(d["held"].split(",")),
                "waiting": None if d["waiting"] == "-" else d["waiting"],
            }
        elif kind == "lock":
            d = kv(rest)
            st["locks"][d["name"]] = {
                "owner": int(d["owner"]),
                "queue": [] if d["queue"] == "-" else [int(x) for x in d["queue"].split(",")],
            }
        elif kind == "edge":
            d = kv(rest)
            st["edges"].append((int(d["from"]), int(d["to"]), d["resource"]))
        elif kind == "cycle":
            st["cycle"] = None if rest == "none" else rest
    return st


def poll_until(fn, timeout=5.0, interval=0.02, message="condition"):
    deadline = time.time() + t(timeout)
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    raise TestFailure(f"timed out waiting for {message}")


class ProcessClient:
    """A real bin/lock_client process driven through its stdin/stdout."""

    def __init__(self, port, name, extra_args=()):
        self.proc = subprocess.Popen(
            [str(BIN_DIR / "lock_client"), "--port", str(port), "--name", name, *extra_args],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, bufsize=1)
        self.lines = queue.Queue()
        self.output = []
        threading.Thread(target=self._pump, daemon=True).start()
        m = re.search(r"as client id (\d+)", self.expect("as client id"))
        self.id = int(m.group(1))

    def _pump(self):
        for line in self.proc.stdout:
            self.output.append(line)
            self.lines.put(line)

    def send(self, line):
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()

    def expect(self, text, timeout=5.0):
        deadline = time.time() + t(timeout)
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                raise TestFailure(f"lock_client never printed {text!r}; output:\n{''.join(self.output)}")
            try:
                line = self.lines.get(timeout=remaining)
            except queue.Empty:
                continue
            if text in line:
                return line

    def kill(self):
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.wait()


# --------------------------------------------------------------------------
# Tests
# --------------------------------------------------------------------------
TESTS = []


def test(code, description, timeout=30, server_args=()):
    def wrap(fn):
        TESTS.append({"code": code, "name": fn.__name__, "description": description,
                      "fn": fn, "timeout": timeout, "server_args": server_args})
        return fn
    return wrap


@test("A", "Server startup; several clients connect and get unique session ids")
def test_startup_and_connection(srv):
    clients = [Client(srv.port, name=n) for n in ("A", "B", "C")]
    ids = [c.id for c in clients]
    check(len(set(ids)) == 3 and min(ids) > 0, f"ids not unique: {ids}")
    check(clients[0].cmd("PING") == "OK PONG", "PING failed")
    help_reply = clients[1].cmd("HELP").split("\n")
    check(help_reply[0] == f"OK HELP {len(help_reply) - 1}", "HELP line count mismatch")
    st = clients[2].status()
    check(st["server"]["clients"] == "3", f"server reports {st['server']['clients']} clients")
    check({st["clients"][i]["name"] for i in ids} == {"A", "B", "C"}, "names not recorded")
    srv.wait_log(rf"Client {ids[2]} connected from 127\.0\.0\.1:\d+")


@test("B", "Exclusive locking: B cannot own X until A releases it")
def test_exclusive_lock(srv):
    a, b = Client(srv.port, "A"), Client(srv.port, "B")
    check(a.cmd("LOCK X") == "OK GRANTED X", "A should get X")
    check(b.cmd("LOCK X") == f"OK QUEUED X owner={a.id} position=1", "B should be queued")
    check(b.no_event("EVENT GRANTED", 0.3), "B was granted X while A holds it")
    st = a.status()
    check(st["locks"]["X"] == {"owner": a.id, "queue": [b.id]}, f"bad lock table {st['locks']}")
    check(st["clients"][b.id]["waiting"] == "X", "B should be waiting for X")
    check(b.cmd("TRYLOCK X") == f"ERR BUSY X owner={a.id}", "TRYLOCK must fail while A holds X")
    check(a.cmd("UNLOCK X") == "OK RELEASED X", "A unlock failed")
    ev = b.wait_event("EVENT GRANTED X")
    check(re.match(r"EVENT GRANTED X waited_ms=\d+$", ev), f"bad grant event {ev!r}")
    st = a.status()
    check(st["locks"]["X"] == {"owner": b.id, "queue": []}, "B should now own X")
    check(st["clients"][a.id]["held"] == set(), "A should hold nothing")


@test("C", "Independent resources: A holds X, B gets Y without blocking")
def test_independent_resources(srv):
    a, b = Client(srv.port, "A"), Client(srv.port, "B")
    check(a.cmd("LOCK X") == "OK GRANTED X", "A LOCK X")
    start = time.time()
    check(b.cmd("LOCK Y") == "OK GRANTED Y", "B must get Y immediately")
    check(time.time() - start < t(0.5), "LOCK Y took too long")
    st = a.status()
    check(st["locks"]["X"]["owner"] == a.id and st["locks"]["Y"]["owner"] == b.id, "owners wrong")
    check(st["edges"] == [], "no client should be waiting")


@test("D", "Ownership validation and non-re-entrant locks")
def test_ownership_validation(srv):
    a, b = Client(srv.port, "A"), Client(srv.port, "B")
    check(a.cmd("LOCK X") == "OK GRANTED X", "A LOCK X")
    check(b.cmd("UNLOCK X") == f"ERR NOT_OWNER X owner={a.id}", "B must not unlock A's lock")
    check(a.status()["locks"]["X"]["owner"] == a.id, "X must still belong to A")
    check(b.cmd("UNLOCK Z") == "ERR NOT_HELD Z", "unlocking a free lock")
    check(a.cmd("LOCK X") == "ERR ALREADY_OWNER X", "re-locking must be rejected")
    check(a.cmd("TRYLOCK X") == "ERR ALREADY_OWNER X", "re-trylocking must be rejected")
    check(a.cmd("UNLOCK X") == "OK RELEASED X", "A unlock")
    check(a.cmd("UNLOCK X") == "ERR NOT_HELD X", "double unlock must be rejected")
    srv.wait_log(rf"Client {b.id}\(B\) tried to release lock X owned by {a.id}\(A\) - rejected")


@test("E", "Wait queue: several waiters are served in FIFO order; CANCEL removes a waiter")
def test_fifo_queue(srv):
    a = Client(srv.port, "A")
    waiters = [Client(srv.port, n) for n in ("B", "C", "D")]
    e = Client(srv.port, "E")
    check(a.cmd("LOCK X") == "OK GRANTED X", "A LOCK X")
    for pos, w in enumerate(waiters, start=1):
        check(w.cmd("LOCK X") == f"OK QUEUED X owner={a.id} position={pos}", f"{w.name} position")
    check(e.cmd("LOCK X") == f"OK QUEUED X owner={a.id} position=4", "E queued")
    check(e.cmd("CANCEL X") == "OK CANCELLED X", "E cancels")
    check(e.cmd("CANCEL") == "ERR NOT_WAITING -", "nothing left to cancel")
    check(a.status()["locks"]["X"]["queue"] == [w.id for w in waiters], "queue order after cancel")
    holder = a
    for i, w in enumerate(waiters):
        check(holder.cmd("UNLOCK X") == "OK RELEASED X", f"{holder.label()} unlock")
        w.wait_event("EVENT GRANTED X")
        for later in waiters[i + 1:]:
            check(later.no_event("EVENT GRANTED", 0.1), f"{later.name} granted out of order")
        holder = w
    check(holder.cmd("UNLOCK X") == "OK RELEASED X", "last unlock")
    check(e.no_event("EVENT GRANTED", 0.1), "cancelled request must never be granted")
    st = a.status()
    check(st["locks"] == {} and st["edges"] == [], f"table should be empty: {st['locks']}")


def build_two_way_deadlock(srv):
    a, b = Client(srv.port, "A"), Client(srv.port, "B")
    check(a.cmd("LOCK X") == "OK GRANTED X", "A LOCK X")
    check(b.cmd("LOCK Y") == "OK GRANTED Y", "B LOCK Y")
    check(a.cmd("LOCK Y") == f"OK QUEUED Y owner={b.id} position=1", "A waits for Y")
    st = a.status()
    check(st["edges"] == [(a.id, b.id, "Y")], f"wait-for graph should be A->B: {st['edges']}")
    check(st["cycle"] is None, "no cycle yet")
    check(b.cmd("LOCK X") == f"OK QUEUED X owner={a.id} position=1", "B's request is queued first")
    return a, b


@test("F", "Deadlock detection: A holds X, B holds Y, A waits Y, B requests X => cycle A->B->A")
def test_deadlock_detection(srv):
    a, b = build_two_way_deadlock(srv)
    ev = b.wait_event("EVENT ABORTED X")
    m = re.match(r"EVENT ABORTED X reason=DEADLOCK cycle=(\S+)$", ev)
    check(m, f"bad abort event {ev!r}")
    cycle = m.group(1)
    check(f"{a.id}(A)-[Y]->{b.id}(B)" in cycle and f"{b.id}(B)-[X]->{a.id}(A)" in cycle,
          f"cycle does not describe A->B->A: {cycle}")
    srv.wait_log(r"DEADLOCK detected! cycle: .*waits for Y.*waits for X|DEADLOCK detected! cycle: .*waits for X.*waits for Y")
    srv.wait_log(rf"RECOVERY: aborted request #\d+ of client {b.id}\(B\) for lock X")
    st = a.status()
    check(st["server"]["deadlocks_detected"] == "1", "server must count exactly one deadlock")
    check(a.no_event("EVENT ABORTED", 0.2), "only the victim's request may be aborted")


@test("G", "Deadlock recovery: cycle broken, state consistent, both clients make progress")
def test_deadlock_recovery(srv):
    a, b = build_two_way_deadlock(srv)
    b.wait_event("EVENT ABORTED X")
    st = a.status()
    check(st["cycle"] is None, f"cycle still present: {st['cycle']}")
    check(st["edges"] == [(a.id, b.id, "Y")], f"only A->B should remain: {st['edges']}")
    check(st["clients"][b.id]["waiting"] is None, "victim must no longer wait")
    check(st["clients"][b.id]["held"] == {"Y"}, "victim keeps the locks it holds")
    check(st["locks"]["X"]["queue"] == [], "aborted request must leave X's queue")
    check(st["clients"][a.id]["waiting"] == "Y", "A still waits for Y")
    srv.wait_log(r"no cycle, deadlock resolved")
    # The victim backs off: releases its locks; A can now finish.
    check(b.cmd("UNLOCKALL") == "OK RELEASED_ALL count=1 locks=Y", "victim releases Y")
    a.wait_event("EVENT GRANTED Y")
    check(a.status()["clients"][a.id]["held"] == {"X", "Y"}, "A should hold X and Y")
    # The victim retries and gets X after A finishes.
    check(b.cmd("LOCK X") == f"OK QUEUED X owner={a.id} position=1", "victim retries")
    check(a.cmd("UNLOCKALL") == "OK RELEASED_ALL count=2 locks=X,Y", "A finishes")
    b.wait_event("EVENT GRANTED X")
    st = a.status()
    check(st["locks"] == {"X": {"owner": b.id, "queue": []}}, f"final table wrong: {st['locks']}")


@test("G2", "Three-client deadlock A->B->C->A is detected and broken")
def test_three_way_deadlock(srv):
    a, b, c = Client(srv.port, "A"), Client(srv.port, "B"), Client(srv.port, "C")
    for cl, r in ((a, "X"), (b, "Y"), (c, "Z")):
        check(cl.cmd(f"LOCK {r}") == f"OK GRANTED {r}", f"{cl.name} LOCK {r}")
    check(a.cmd("LOCK Y").startswith("OK QUEUED Y"), "A waits Y")
    check(b.cmd("LOCK Z").startswith("OK QUEUED Z"), "B waits Z")
    check(c.cmd("LOCK X").startswith("OK QUEUED X"), "C requests X")
    ev = c.wait_event("EVENT ABORTED X")
    for cl in (a, b, c):
        check(f"{cl.id}({cl.name})" in ev, f"{cl.name} missing from cycle {ev}")
    check(a.status()["cycle"] is None, "cycle must be gone")
    check(c.cmd("UNLOCKALL").startswith("OK RELEASED_ALL count=1"), "C backs off")
    b.wait_event("EVENT GRANTED Z")
    check(b.cmd("UNLOCKALL").startswith("OK RELEASED_ALL count=2"), "B finishes")
    a.wait_event("EVENT GRANTED Y")


@test("G3", "Control experiment: with detection OFF the same deadlock persists (proves the detector does the work)",
      server_args=("--no-deadlock-detection",))
def test_detection_disabled_control(srv):
    a, b = build_two_way_deadlock(srv)
    check(b.no_event("EVENT ABORTED", 0.5) and a.no_event("EVENT", 0.1), "nothing may be aborted")
    st = a.status()
    check(st["server"]["detection"] == "off", "detection should be off")
    check(st["cycle"] is not None and "-[X]->" in st["cycle"] and "-[Y]->" in st["cycle"],
          f"STATUS must show the live cycle: {st['cycle']}")
    check(sorted(st["edges"]) == sorted([(a.id, b.id, "Y"), (b.id, a.id, "X")]), "two edges expected")
    # A crash of one participant is the only thing that ends it here.
    b.crash()
    a.wait_event("EVENT GRANTED Y")


@test("H", "Holder crash: lock_client process holding X is killed (SIGKILL); waiter B gets X")
def test_holder_crash(srv):
    holder = ProcessClient(srv.port, "A")
    try:
        holder.send("LOCK X")
        holder.expect("OK GRANTED X")
        b = Client(srv.port, "B")
        check(b.cmd("LOCK X") == f"OK QUEUED X owner={holder.id} position=1", "B queued behind A")
        os.kill(holder.proc.pid, signal.SIGKILL)  # a real, unannounced crash
        holder.proc.wait()
        ev = b.wait_event("EVENT GRANTED X")
        check("waited_ms=" in ev, "grant event format")
        srv.wait_log(rf"Client {holder.id} disconnected: (connection closed by peer \(EOF\)|socket error)")
        srv.wait_log(rf"cleanup: releasing lock X held by disconnected client {holder.id}\(A\)")
        srv.wait_log(rf"Lock X granted to client {b.id}\(B\)")
        st = b.status()
        check(holder.id not in st["clients"], "dead client must be forgotten")
        check(st["locks"]["X"]["owner"] == b.id, "B owns X")
    finally:
        holder.kill()


@test("I", "Waiter disconnect: pending requests of disconnected clients disappear from the queue")
def test_waiter_disconnect(srv):
    a, b, c, d = (Client(srv.port, n) for n in ("A", "B", "C", "D"))
    check(a.cmd("LOCK X") == "OK GRANTED X", "A LOCK X")
    for w in (b, c, d):
        check(w.cmd("LOCK X").startswith("OK QUEUED X"), f"{w.name} queued")
    b.crash()   # abortive close (RST)
    d.close()   # orderly close (FIN)
    poll_until(lambda: a.status()["locks"]["X"]["queue"] == [c.id], message="queue == [C]")
    srv.wait_log(rf"removed pending request of client {b.id}\(B\) from the queue of lock X")
    srv.wait_log(rf"removed pending request of client {d.id}\(D\) from the queue of lock X")
    check(a.cmd("UNLOCK X") == "OK RELEASED X", "A unlock")
    c.wait_event("EVENT GRANTED X")
    check(a.status()["locks"]["X"] == {"owner": c.id, "queue": []}, "C must own X")


@test("I2", "Disconnect in the middle of a request (LOCK sent, socket reset at once), 50 times")
def test_disconnect_during_request(srv):
    holder = Client(srv.port, "H")
    check(holder.cmd("LOCK X") == "OK GRANTED X", "holder LOCK X")
    for i in range(50):
        s = socket.create_connection(("127.0.0.1", srv.port), timeout=t(5))
        s.sendall(b"LOCK X\nLOCK Y\n" if i % 2 else b"LOCK X\n")
        s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
        s.close()
    st = poll_until(lambda: (lambda s: s if s["server"]["clients"] == "1" else None)(holder.status()),
                    message="all 50 short-lived clients cleaned up")
    check(st["locks"] == {"X": {"owner": holder.id, "queue": []}}, f"stale state left: {st['locks']}")
    check(holder.cmd("UNLOCK X") == "OK RELEASED X", "holder still works")


@test("J", "Concurrency: 8 clients x 150 lock/unlock cycles on 4 shared locks; mutual exclusion verified",
      timeout=60)
def test_concurrent_clients(srv):
    n_clients, iterations, resources = 8, 150, ["R0", "R1", "R2", "R3"]
    inside = {r: None for r in resources}
    guard = threading.Lock()
    errors, grants = [], [0]

    def worker(idx):
        try:
            c = Client(srv.port, f"W{idx}")
            rng = random.Random(idx)
            for _ in range(iterations):
                r = rng.choice(resources)
                reply = c.cmd(f"LOCK {r}")
                if reply.startswith("OK QUEUED"):
                    c.wait_event(f"EVENT GRANTED {r}", timeout=20)
                else:
                    check(reply == f"OK GRANTED {r}", f"unexpected {reply!r}")
                with guard:  # the critical section check
                    if inside[r] is not None:
                        errors.append(f"{r} granted to W{idx} while W{inside[r]} holds it")
                    inside[r] = idx
                    grants[0] += 1
                if rng.random() < 0.3:
                    time.sleep(rng.random() / 1000)
                with guard:
                    inside[r] = None  # leave BEFORE the server can grant to anyone else
                check(c.cmd(f"UNLOCK {r}") == f"OK RELEASED {r}", "unlock failed")
            c.cmd("QUIT")
        except Exception as e:  # noqa: BLE001 - report everything
            errors.append(f"W{idx}: {e!r}")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n_clients)]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=t(50))
    check(not any(th.is_alive() for th in threads), "workers did not finish")
    check(not errors, "errors: " + "; ".join(errors[:5]))
    check(grants[0] == n_clients * iterations, f"grants {grants[0]}")
    obs = Client(srv.port, "obs")
    st = poll_until(lambda: (lambda s: s if s["server"]["clients"] == "1" else None)(obs.status()),
                    message="workers disconnected")
    check(st["locks"] == {} and st["edges"] == [], "lock table must be empty at the end")


@test("J2", "10 clients send LOCK X at the same instant: exactly one GRANTED, the rest queued and served FIFO")
def test_simultaneous_requests(srv):
    clients = [Client(srv.port, f"S{i}") for i in range(10)]
    barrier = threading.Barrier(len(clients))
    replies = {}

    def go(c):
        barrier.wait()
        replies[c.id] = c.cmd("LOCK X")

    threads = [threading.Thread(target=go, args=(c,)) for c in clients]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=t(10))
    granted = [cid for cid, r in replies.items() if r == "OK GRANTED X"]
    check(len(granted) == 1, f"exactly one client must win, got {granted}")
    positions = {}
    for cid, r in replies.items():
        m = re.match(r"OK QUEUED X owner=(\d+) position=(\d+)$", r)
        if cid != granted[0]:
            check(m and int(m.group(1)) == granted[0], f"bad reply {r!r}")
            positions[int(m.group(2))] = cid
    check(sorted(positions) == list(range(1, 10)), f"positions must be 1..9: {sorted(positions)}")
    by_id = {c.id: c for c in clients}
    holder = by_id[granted[0]]
    for pos in range(1, 10):
        check(holder.cmd("UNLOCK X") == "OK RELEASED X", "unlock")
        holder = by_id[positions[pos]]
        holder.wait_event("EVENT GRANTED X")
    check(holder.cmd("UNLOCK X") == "OK RELEASED X", "final unlock")


@test("K", "Malformed, oversized, fragmented and pipelined input is handled safely")
def test_malformed_input(srv):
    bystander = Client(srv.port, "OK")
    check(bystander.cmd("LOCK SAFE") == "OK GRANTED SAFE", "bystander lock")
    c = Client(srv.port, "M")
    check(c.cmd("FROBNICATE X").startswith("ERR UNKNOWN_COMMAND"), "unknown command")
    check(c.cmd("LOCK") == "ERR BAD_ARGS usage: LOCK <resource>", "missing argument")
    check(c.cmd("LOCK A B") == "ERR BAD_ARGS usage: LOCK <resource>", "extra argument")
    check(c.cmd("LOCK a/b").startswith("ERR BAD_NAME"), "illegal characters")
    check(c.cmd("LOCK " + "x" * 65).startswith("ERR BAD_NAME"), "name too long")
    check(c.cmd("LOCK " + "x" * 64) == "OK GRANTED " + "x" * 64, "64-char name is legal")
    c.send_raw(b"LOCK \x00\x01\xff\n")
    check(c.read_reply().startswith("ERR BAD_REQUEST"), "binary garbage")
    c.send_raw(b"L" * 300 + b"\n")
    check(c.read_reply() == "ERR LINE_TOO_LONG max=256", "300-byte line")
    c.send_raw(b"A" * 100_000)  # 100 KB with no newline at all...
    check(c.read_reply() == "ERR LINE_TOO_LONG max=256", "100 KB line")
    c.send_raw(b"BBBB\nPING\n")  # ...whose tail is discarded up to the newline
    check(c.read_reply() == "OK PONG", "connection must still work after oversized input")
    for ch in b"LOCK frag\n":  # one byte per TCP segment
        c.send_raw(bytes([ch]))
        time.sleep(0.002)
    check(c.read_reply() == "OK GRANTED frag", "fragmented command")
    c.send_raw(b"PING\nTRYLOCK p1\r\nunlock p1\n\n   \nstatus\n")  # pipelined, CRLF, lower case
    check(c.read_reply() == "OK PONG", "pipelined 1")
    check(c.read_reply() == "OK GRANTED p1", "pipelined 2 (CRLF)")
    check(c.read_reply() == "OK RELEASED p1", "pipelined 3 (lower case)")
    check(c.read_reply().startswith("OK STATUS"), "pipelined 4 (blank lines ignored)")
    check(bystander.cmd("PING") == "OK PONG", "other sessions unaffected")
    check(bystander.status()["locks"]["SAFE"]["owner"] == bystander.id, "bystander lock intact")
    check(srv.alive(), "server must survive")


@test("K2", "A client that never reads its replies is disconnected; other clients are not slowed down",
      timeout=60)
def test_slow_consumer(srv):
    fast = Client(srv.port, "fast")
    slow = socket.create_connection(("127.0.0.1", srv.port), timeout=t(5))
    slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    stop = threading.Event()

    def flood():
        try:
            while not stop.is_set():
                slow.sendall(b"STATUS\n" * 500)
        except OSError:
            pass  # expected: the server disconnects us

    th = threading.Thread(target=flood, daemon=True)
    th.start()
    worst = 0.0
    for i in range(200):
        start = time.time()
        check(fast.cmd(f"LOCK f{i}") == f"OK GRANTED f{i}", "fast LOCK")
        check(fast.cmd(f"UNLOCK f{i}") == f"OK RELEASED f{i}", "fast UNLOCK")
        worst = max(worst, time.time() - start)
    check(worst < t(0.5), f"fast client was slowed down: worst round trip {worst:.3f}s")
    srv.wait_log(r"is not reading its messages; disconnecting it|Send to client \d+ failed", timeout=20)
    stop.set()
    slow.close()
    check(fast.cmd("PING") == "OK PONG", "fast client still served")


@test("L", "Graceful shutdown notifies clients; restart on the same port works; state is not persisted")
def test_shutdown_and_restart(srv):
    a = Client(srv.port, "A")
    check(a.cmd("LOCK X") == "OK GRANTED X", "A LOCK X")
    port = srv.port
    code = srv.stop(signal.SIGTERM)
    check(code == 0, f"server exit code {code}")
    check(a.wait_event("EVENT SHUTDOWN") is not None, "client must be told about the shutdown")
    try:
        extra = a.read_line(timeout=2)
        check(False, f"connection should be closed, got {extra!r}")
    except ConnectionClosed:
        pass
    check("Server stopped" in srv.log(), "shutdown log line")
    proc = subprocess.run([str(BIN_DIR / "lock_client"), "--port", str(port)], input="PING\n",
                          capture_output=True, text=True, timeout=t(10))
    check(proc.returncode == 1 and "cannot connect" in proc.stderr, "client must report server down")
    srv2 = ServerProcess(srv.name + "_restart", port=port).start()
    try:
        b = Client(srv2.port, "B")
        check(b.cmd("LOCK X") == "OK GRANTED X", "fresh server has an empty lock table")
    finally:
        check(srv2.stop() == 0, "restarted server exit code")


@test("L2", "Server crash (SIGKILL): a running lock_client detects the lost connection and exits")
def test_server_crash_detected_by_client(srv):
    pc = ProcessClient(srv.port, "A")
    try:
        pc.send("LOCK X")
        pc.expect("OK GRANTED X")
        srv.stop(signal.SIGKILL)
        pc.expect("connection to the lock server was lost")
        check(pc.proc.wait(timeout=t(5)) == 3, "client exit code must be 3")
    finally:
        pc.kill()


@test("M", "Stress: 3000 sequential cycles + 2 clients alternating 500 times on one lock", timeout=90)
def test_stress_repeated(srv):
    c = Client(srv.port, "solo")
    for i in range(3000):
        check(c.cmd("LOCK hot") == "OK GRANTED hot", f"iteration {i}")
        check(c.cmd("UNLOCK hot") == "OK RELEASED hot", f"iteration {i}")
    a, b = Client(srv.port, "A"), Client(srv.port, "B")
    check(a.cmd("LOCK ping") == "OK GRANTED ping", "A first")
    for _ in range(500):
        check(b.cmd("LOCK ping").startswith("OK QUEUED"), "B queues")
        check(a.cmd("UNLOCK ping") == "OK RELEASED ping", "A releases")
        b.wait_event("EVENT GRANTED ping")
        check(a.cmd("LOCK ping").startswith("OK QUEUED"), "A queues")
        check(b.cmd("UNLOCK ping") == "OK RELEASED ping", "B releases")
        a.wait_event("EVENT GRANTED ping")
    st = c.status()
    check(int(st["server"]["grants"]) == 3000 + 1 + 1000, f"grant count {st['server']['grants']}")


@test("M2", "Randomised deadlock stress: 6 clients take 2 of 3 locks in random order; victims back off and retry",
      timeout=120)
def test_random_deadlock_stress(srv):
    n_clients, rounds, resources = 6, 40, ["X", "Y", "Z"]
    inside = {r: None for r in resources}
    guard = threading.Lock()
    errors, aborts = [], [0]

    def worker(idx):
        try:
            c = Client(srv.port, f"D{idx}")
            rng = random.Random(100 + idx)
            done = 0
            while done < rounds:
                first, second = rng.sample(resources, 2)
                ok = True
                for r in (first, second):
                    reply = c.cmd(f"LOCK {r}")
                    if reply.startswith("OK QUEUED"):
                        ev = c.wait_event("EVENT ", timeout=30)
                        while ev.startswith("EVENT WARNING"):  # prediction warnings are informational
                            ev = c.wait_event("EVENT ", timeout=30)
                        if ev.startswith("EVENT ABORTED"):
                            check(f"ABORTED {r} reason=DEADLOCK" in ev, f"bad abort {ev!r}")
                            ok = False
                            break
                        check(ev.startswith(f"EVENT GRANTED {r}"), f"unexpected event {ev!r}")
                    else:
                        check(reply == f"OK GRANTED {r}", f"unexpected reply {reply!r}")
                if ok:
                    with guard:
                        for r in (first, second):
                            if inside[r] is not None:
                                errors.append(f"{r} double-granted")
                            inside[r] = idx
                    with guard:
                        for r in (first, second):
                            inside[r] = None
                    done += 1
                else:
                    with guard:
                        aborts[0] += 1
                c.cmd("UNLOCKALL")  # release everything (victims back off here)
                if not ok:
                    time.sleep(rng.random() * 0.005)
            c.cmd("QUIT")
        except Exception as e:  # noqa: BLE001
            errors.append(f"D{idx}: {e!r}")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n_clients)]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=t(110))
    check(not any(th.is_alive() for th in threads), "workers stuck (liveness failure)")
    check(not errors, "errors: " + "; ".join(errors[:5]))
    obs = Client(srv.port, "obs")
    st = poll_until(lambda: (lambda s: s if s["server"]["clients"] == "1" else None)(obs.status()),
                    message="workers disconnected")
    check(st["locks"] == {}, "table must be empty")
    detected = int(st["server"]["deadlocks_detected"])
    check(detected == aborts[0], f"every abort must match a detected deadlock ({detected} vs {aborts[0]})")
    print(f"      ({n_clients * rounds} rounds completed, {detected} deadlocks detected and resolved)")


@test("N", "Real lock_client CLI: scripted session works and prints friendly results")
def test_client_cli(srv):
    script = "LOCK X\nTRYLOCK Y\nSTATUS\nUNLOCK X\nUNLOCK X\nBOGUS\nQUIT\n"
    proc = subprocess.run([str(BIN_DIR / "lock_client"), "--port", str(srv.port), "--name", "cli"],
                          input=script, capture_output=True, text=True, timeout=t(10))
    out = proc.stdout
    check(proc.returncode == 0, f"exit code {proc.returncode}: {proc.stderr}")
    for expected in ("OK GRANTED X", "you now hold lock 'X'", "OK GRANTED Y", "OK STATUS",
                     "lock name=X owner=", "OK RELEASED X", "ERR NOT_HELD X",
                     "ERR UNKNOWN_COMMAND", "OK BYE"):
        check(expected in out, f"missing {expected!r} in client output:\n{out}")
    srv.wait_log(r"cleanup: releasing lock Y held by disconnected client \d+\(cli\)")


@test("O", "Dashboard: shows real owners, queues, wait-for edges and the last resolved deadlock")
def test_dashboard(srv):
    a, b = build_two_way_deadlock(srv)
    b.wait_event("EVENT ABORTED X")
    st = a.status()
    check(st["cycle"] is None, "deadlock should be resolved")
    proc = subprocess.run([sys.executable, str(ROOT / "scripts" / "dashboard.py"), "--port", str(srv.port),
                           "--once", "--ascii"], capture_output=True, text=True, timeout=t(15))
    out = proc.stdout
    check(proc.returncode == 0, f"dashboard exit code {proc.returncode}: {proc.stderr}")
    for expected in (f"{a.id} (A)", f"{b.id} (B)", "Y (queued)",
                     f"{a.id} (A) --waits for Y---> {b.id} (B)", "cycle check: no cycle",
                     f"{a.id}(A)-[Y]->{b.id}(B)-[X]->{a.id}(A)", f"victim {b.id}(B)",
                     "deadlocks 1", "detection ON"):
        check(expected in out, f"missing {expected!r} in dashboard output:\n{out}")
    proc = subprocess.run([sys.executable, str(ROOT / "scripts" / "dashboard.py"), "--port", "1",
                           "--once"], capture_output=True, text=True, timeout=t(15))
    check(proc.returncode != 0 and "cannot reach lock server" in proc.stderr, "server-down message")


# --------------------------------------------------------------------------
# Server crash recovery (--state-dir journal + RESUME)
# --------------------------------------------------------------------------
def durable_server(name, state_dir, grace_ms=8000, port=0):
    args = ["--state-dir", str(state_dir), "--recovery-grace-ms", str(grace_ms)]
    return ServerProcess(name, extra_args=args, port=port)


def check_clean_log(server):
    log = server.log()
    check("INVARIANT VIOLATION" not in log, f"{server.name}: invariant violation")
    check("[ERROR]" not in log, f"{server.name}: server logged an ERROR")


@test("P", "Server crash recovery: after SIGKILL + restart on the same --state-dir, RESUME gives the locks back")
def test_crash_recovery_resume(srv):
    state = Path(tempfile.mkdtemp(prefix="dlm_state_"))
    s1 = durable_server(srv.name + "_before_crash", state).start()
    a = Client(s1.port, "A")
    b = Client(s1.port, "B")
    check(a.epoch == 1, f"fresh state dir must start at epoch 1, got {a.epoch}")
    check(re.fullmatch(r"[0-9a-f]{16}", a.session) and a.session != b.session, "session tokens")
    check(a.cmd("LOCK X") == "OK GRANTED X" and a.cmd("LOCK Y") == "OK GRANTED Y", "A takes X, Y")
    check(b.cmd("LOCK Z") == "OK GRANTED Z", "B takes Z")
    check(b.cmd("LOCK X").startswith("OK QUEUED X"), "B waits for X")
    s1.stop(signal.SIGKILL)  # crash: no cleanup code runs at all
    check_clean_log(s1)

    s2 = durable_server(srv.name + "_after_crash", state).start()
    try:
        s2.wait_log(r"3 lock\(s\) were held when the previous server \(epoch 1\) stopped")
        c = Client(s2.port, "C")
        check(c.epoch == 2, "epoch must increase after a restart")
        st = c.status()
        check(st["server"]["persistence"] == "on" and st["server"]["recovering"] == "2",
              f"two recovered sessions expected: {st['server']}")
        check(set(st["locks"]) == {"X", "Y", "Z"}, f"recovered locks {set(st['locks'])}")
        check(st["locks"]["X"]["queue"] == [], "wait queues are not persisted")
        recovered = {cid for cid, cl in st["clients"].items() if cl["held"]}
        check(len(recovered) == 2, "X,Y and Z belong to two recovered sessions")
        check(c.cmd("TRYLOCK X").startswith("ERR BUSY X"), "recovered lock is reserved, not free")
        check(c.cmd("LOCK Y").startswith("OK QUEUED Y"), "C queues behind the recovered owner")

        a2 = Client(s2.port, "A")
        check(a2.cmd(f"RESUME {a.session}") == f"OK RESUMED session={a.session} count=2 locks=X,Y",
              "A gets X and Y back")
        check(a2.cmd("UNLOCK Y") == "OK RELEASED Y", "A really owns Y again")
        check(c.wait_event("EVENT GRANTED Y") is not None, "C is served after A releases Y")
        d = Client(s2.port, "D")
        check(d.cmd(f"RESUME {a.session}").startswith("ERR UNKNOWN_SESSION"),
              "a session can be resumed only once")
        st = c.status()
        check(st["server"]["recovering"] == "1", "only B is still outstanding")
        check(c.cmd("UNLOCK X").startswith("ERR NOT_OWNER"), "ownership checks still apply")
    finally:
        check(s2.stop() == 0, "restarted server exit code")
    check_clean_log(s2)


@test("P2", "Grace period: locks of a crashed-over session that never RESUMEs are released to waiters")
def test_crash_recovery_grace_expiry(srv):
    state = Path(tempfile.mkdtemp(prefix="dlm_state_"))
    s1 = durable_server(srv.name + "_before_crash", state, grace_ms=1500).start()
    a = Client(s1.port, "A")
    check(a.cmd("LOCK X") == "OK GRANTED X", "A takes X")
    s1.stop(signal.SIGKILL)
    s2 = durable_server(srv.name + "_after_crash", state, grace_ms=1500).start()
    try:
        b = Client(s2.port, "B")
        start = time.time()
        check(b.cmd("LOCK X").startswith("OK QUEUED X"), "X is reserved for A during the grace period")
        check(b.wait_event("EVENT GRANTED X", timeout=6) is not None, "B gets X after the grace period")
        waited = time.time() - start
        check(waited >= 1.0, f"X was released too early ({waited:.2f}s)")
        s2.wait_log(r"Grace period over: recovered session 1\(A\) did not RESUME")
        late = Client(s2.port, "A")
        check(late.cmd(f"RESUME {a.session}").startswith("ERR UNKNOWN_SESSION"),
              "too late: A's locks may now belong to someone else")
        check(b.status()["server"]["recovering"] == "0", "recovery finished")
    finally:
        check(s2.stop() == 0, "restarted server exit code")
    check_clean_log(s2)


@test("P3", "Real lock_client --reconnect survives a server crash and keeps its locks; warns when they are lost")
def test_crash_recovery_client_reconnect(srv):
    state = Path(tempfile.mkdtemp(prefix="dlm_state_"))
    s1 = durable_server(srv.name + "_1", state).start()
    port = s1.port
    pc = ProcessClient(port, "A", ["--reconnect", "--reconnect-timeout", "15000"])
    s2 = s3 = None
    try:
        pc.send("LOCK X")
        pc.expect("OK GRANTED X")
        s1.stop(signal.SIGKILL)
        pc.expect("Reconnecting")
        s2 = durable_server(srv.name + "_2", state, port=port).start()
        pc.expect("crash recovery worked: you still own X", timeout=10)
        pc.send("UNLOCK X")
        pc.expect("OK RELEASED X")
        pc.send("LOCK Q")
        pc.expect("OK GRANTED Q")
        # Restart WITHOUT a journal: the client must say loudly that Q is lost.
        s2.stop(signal.SIGKILL)
        s3 = ServerProcess(srv.name + "_3_no_journal", port=port).start()
        pc.expect("ERR PERSISTENCE_OFF", timeout=10)
        pc.expect("could NOT be recovered")
        pc.send("QUIT")
        pc.expect("OK BYE")
        check(pc.proc.wait(timeout=t(5)) == 0, "client exit code")
    finally:
        pc.kill()
        for s in (s2, s3):
            if s is not None:
                s.stop(signal.SIGKILL if s is s2 else signal.SIGTERM)
    check_clean_log(s1)


@test("P4", "Journal robustness: torn/corrupt tail ignored, shared state dir refused, clean shutdown leaves nothing")
def test_journal_robustness(srv):
    state = Path(tempfile.mkdtemp(prefix="dlm_state_"))
    s1 = durable_server(srv.name + "_1", state).start()
    a = Client(s1.port, "A")
    check(a.cmd("LOCK X") == "OK GRANTED X", "A takes X")
    s1.stop(signal.SIGKILL)
    journal = state / "dlm.journal"
    with open(journal, "a") as f:
        f.write("G Y 0123456789abcdef *00000000\n")  # wrong checksum
        f.write("G Z 0123")                          # torn write: the crash hit mid-line
    s2 = durable_server(srv.name + "_2", state).start()
    try:
        s2.wait_log(r"discarded 2 torn/corrupt record")
        c = Client(s2.port, "C")
        check(set(c.status()["locks"]) == {"X"}, "only the valid record is recovered")
        try:
            durable_server(srv.name + "_duplicate", state).start()
            check(False, "a second server on the same state dir must be refused")
        except TestFailure as e:
            check("already used by another lock_server" in str(e), f"unexpected error: {e}")
        a2 = Client(s2.port, "A")
        check(a2.cmd(f"RESUME {a.session}").startswith("OK RESUMED"), "resume after torn tail")
    finally:
        check(s2.stop() == 0, "clean shutdown")
    check("nothing to recover" in s2.log(), "clean shutdown message")
    s3 = durable_server(srv.name + "_3", state).start()
    try:
        s3.wait_log(r"0 lock\(s\) were held")
        c = Client(s3.port, "C")
        st = c.status()
        check(st["locks"] == {} and st["server"]["recovering"] == "0" and st["server"]["epoch"] == "3",
              f"clean shutdown must leave an empty lock table: {st['server']}")
    finally:
        check(s3.stop() == 0, "exit code")
    for s in (s1, s2, s3):
        check_clean_log(s)


@test("P5", "RESUME is validated: no journal, after taking a lock, unknown or malformed token")
def test_resume_errors(srv):
    c = Client(srv.port, "C")
    check(c.epoch == 0, "epoch 0 = persistence off")
    check(c.cmd("RESUME 0123456789abcdef").startswith("ERR PERSISTENCE_OFF"), "no --state-dir")
    state = Path(tempfile.mkdtemp(prefix="dlm_state_"))
    s = durable_server(srv.name + "_durable", state).start()
    try:
        d = Client(s.port, "D")
        check(d.cmd("RESUME ffffffffffffffff").startswith("ERR UNKNOWN_SESSION"), "unknown token")
        check(d.cmd("RESUME a/b").startswith("ERR BAD_NAME"), "malformed token")
        check(d.cmd("RESUME").startswith("ERR BAD_ARGS"), "missing token")
        check(d.cmd("LOCK X") == "OK GRANTED X", "D takes X")
        check(d.cmd(f"RESUME {d.session}").startswith("ERR RESUME_NOT_ALLOWED"), "resume must come first")
    finally:
        check(s.stop() == 0, "exit code")
    check_clean_log(s)


# --------------------------------------------------------------------------
# Deadlock prediction (lock-order learning)
# --------------------------------------------------------------------------
@test("Q", "Deadlock prediction: opposite lock orders used at different times are flagged before any deadlock")
def test_prediction_warns(srv):
    a = Client(srv.port, "A")
    b = Client(srv.port, "B")
    for cmd in ("LOCK X", "LOCK Y"):
        check(a.cmd(cmd).startswith("OK GRANTED"), f"A {cmd}")
    check(a.cmd("UNLOCKALL").startswith("OK RELEASED_ALL count=2"), "A releases")
    check(b.cmd("LOCK Y") == "OK GRANTED Y", "B LOCK Y")
    check(b.cmd("LOCK X") == "OK GRANTED X", "no deadlock can happen now: B gets X")
    ev = b.wait_event("EVENT WARNING")
    check(ev == "EVENT WARNING POTENTIAL_DEADLOCK order=Y->X conflicts=X->Y", f"warning text {ev!r}")
    srv.wait_log(r"POTENTIAL DEADLOCK predicted: client 2\(B\) locks in the order Y->X but client 1\(A\)")
    st = b.cmd("STATUS")
    check("prediction mode=warn order_edges=2 potential_deadlocks=1 refused=0" in st, f"STATUS: {st}")
    check("deadlocks_detected=0" in st, "it was a prediction, not a detected deadlock")
    check("last_prediction" in st and "order=Y->X conflicts=X->Y action=warned" in st, "last_prediction line")


@test("Q2", "Prevent mode: the classic A:X->Y / B:Y->X deadlock is refused before it forms",
      server_args=("--deadlock-prediction", "prevent"))
def test_prediction_prevents(srv):
    a = Client(srv.port, "A")
    b = Client(srv.port, "B")
    check(a.cmd("LOCK X") == "OK GRANTED X", "A X")
    check(b.cmd("LOCK Y") == "OK GRANTED Y", "B Y")
    check(a.cmd("LOCK Y").startswith("OK QUEUED Y"), "A waits for Y (learns X->Y)")
    r = b.cmd("LOCK X")
    check(r.startswith("ERR ORDER_VIOLATION X order=Y->X conflicts=X->Y"), f"B must be refused: {r!r}")
    st = parse_status(b.cmd("STATUS"))
    check(st["cycle"] is None and st["server"]["deadlocks_detected"] == "0", "no deadlock ever formed")
    check(st["locks"]["X"]["queue"] == [], "the refused request is not queued")
    check(b.cmd("UNLOCK Y") == "OK RELEASED Y", "B follows the hint")
    check(a.wait_event("EVENT GRANTED Y") is not None, "A proceeds")
    srv.wait_log(r"PREDICTED DEADLOCK prevented")


@test("Q3", "Random stress in prevent mode: 6 clients, random lock orders, zero deadlocks, every round completes",
      timeout=60, server_args=("--deadlock-prediction", "prevent"))
def test_prediction_random_stress(srv):
    resources, rounds, errors, refused = ["r0", "r1", "r2"], 25, [], [0]
    lock = threading.Lock()

    def worker(idx):
        try:
            c = Client(srv.port, f"P{idx}")
            rng = random.Random(1000 + idx)
            for _ in range(rounds):
                pair = rng.sample(resources, 2)
                while True:
                    got = []
                    for r in pair:
                        reply = c.cmd(f"LOCK {r}")
                        if reply.startswith("ERR ORDER_VIOLATION"):
                            with lock:
                                refused[0] += 1
                            break
                        if reply.startswith("OK QUEUED"):
                            ev = c.wait_event(f"EVENT GRANTED {r}", timeout=30)
                            check(ev is not None, "granted")
                        got.append(r)
                    c.cmd("UNLOCKALL")
                    if len(got) == 2:
                        break
                    pair.reverse()  # follow the learned order
            c.close()
        except Exception as e:  # noqa: BLE001
            errors.append(f"P{idx}: {e!r}")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    check(not errors, f"errors: {errors}")
    st = parse_status(Client(srv.port).cmd("STATUS"))
    check(st["server"]["deadlocks_detected"] == "0", f"deadlocks happened: {st['server']}")
    check(st["server"]["requests_aborted"] == "0", "no victims needed")
    check(refused[0] > 0, "the random orders must have triggered refusals")


@test("R", "Hold timeout: a booking counter that hangs while holding a seat loses it to the waiting counter",
      server_args=("--hold-timeout-ms", "500"))
def test_hold_timeout(srv):
    a = Client(srv.port, "A")
    b = Client(srv.port, "B")
    check(a.cmd("LOCK T1:C1:41") == "OK GRANTED T1:C1:41", "A holds the seat")
    check(b.cmd("LOCK T1:C1:41").startswith("OK QUEUED"), "B waits")
    start = time.time()
    check(b.wait_event("EVENT GRANTED T1:C1:41", timeout=5) is not None, "B gets the seat after the timeout")
    check(time.time() - start >= 0.3, "not released too early")
    ev = a.wait_event("EVENT EXPIRED T1:C1:41")
    check("reason=HOLD_TIMEOUT" in ev, f"expiry event {ev!r}")
    check(a.cmd("UNLOCK T1:C1:41").startswith("ERR NOT_OWNER"), "A no longer owns it")
    srv.wait_log(r"Hold timeout: lock T1:C1:41 held by client 1\(A\)")
    check("holds_expired=1" in b.cmd("STATUS"), "counter in STATUS")


# --------------------------------------------------------------------------
# Runner
# --------------------------------------------------------------------------
def run_one(spec):
    srv = ServerProcess(f"{spec['code']}_{spec['name']}", extra_args=spec["server_args"])

    def on_alarm(signum, frame):
        raise TestTimeout(f"test exceeded {spec['timeout'] * TIMEOUT_SCALE:.0f}s")

    signal.signal(signal.SIGALRM, on_alarm)
    start = time.time()
    status, detail = "PASS", ""
    try:
        signal.alarm(int(spec["timeout"] * TIMEOUT_SCALE))
        srv.start()
        spec["fn"](srv)
        if srv.alive():
            code = srv.stop()
            check(code == 0, f"server did not shut down cleanly (exit code {code})")
        log = srv.log()
        check("INVARIANT VIOLATION" not in log, "server reported an invariant violation")
        check("[ERROR]" not in log, "server logged an ERROR")
    except Exception as e:  # noqa: BLE001
        status = "FAIL"
        detail = f"{type(e).__name__}: {e}"
        if not isinstance(e, (TestFailure, TestTimeout)):
            detail += "\n" + traceback.format_exc()
    finally:
        signal.alarm(0)
        srv.stop(signal.SIGKILL, timeout=2)
    return status, detail, time.time() - start, srv.log_path


def main():
    global TIMEOUT_SCALE, BIN_DIR
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("-k", dest="filter", default="", help="only run tests whose name contains this")
    parser.add_argument("--bin-dir", default="bin")
    parser.add_argument("--timeout-scale", type=float, default=1.0)
    parser.add_argument("--report", default=str(ROOT / "results" / "e2e_last_run.md"))
    args = parser.parse_args()
    TIMEOUT_SCALE = args.timeout_scale
    BIN_DIR = (ROOT / args.bin_dir).resolve()
    for exe in ("lock_server", "lock_client"):
        if not (BIN_DIR / exe).exists():
            sys.exit(f"missing {BIN_DIR / exe}; run 'make' first")

    selected = [s for s in TESTS if args.filter.lower() in s["name"].lower()]
    print(f"Running {len(selected)} end-to-end tests against {BIN_DIR}\n")
    results = []
    for spec in selected:
        print(f"[{spec['code']:>3}] {spec['description']}", flush=True)
        status, detail, secs, log_path = run_one(spec)
        results.append((spec, status, detail, secs))
        print(f"      -> {status} ({secs:.2f}s)", flush=True)
        if detail:
            print("      " + detail.replace("\n", "\n      "))
            print(f"      server log: {log_path}")

    passed = sum(1 for r in results if r[1] == "PASS")
    failed = len(results) - passed
    print(f"\nEnd-to-end tests: {passed} passed, {failed} failed, {len(results)} total")

    report = Path(args.report)
    report.parent.mkdir(parents=True, exist_ok=True)
    with open(report, "w") as f:
        f.write("# End-to-end test run (generated by tests/run_tests.py)\n\n")
        f.write(f"- Date: {datetime.datetime.now().isoformat(timespec='seconds')}\n")
        f.write(f"- Platform: {platform.platform()}\n- Python: {platform.python_version()}\n")
        f.write(f"- Binaries: `{args.bin_dir}`\n- Result: **{passed} passed, {failed} failed**\n\n")
        f.write("| Test | Description | Result | Time (s) |\n|---|---|---|---|\n")
        for spec, status, detail, secs in results:
            f.write(f"| {spec['code']} | {spec['description']} | {status} | {secs:.2f} |\n")
        for spec, status, detail, secs in results:
            if detail:
                f.write(f"\n## {spec['code']} failure\n\n```\n{detail}\n```\n")
    print(f"Report written to {report.relative_to(ROOT) if report.is_relative_to(ROOT) else report}")
    sys.exit(0 if failed == 0 else 1)


if __name__ == "__main__":
    main()

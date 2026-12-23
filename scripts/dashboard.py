#!/usr/bin/env python3
"""Live terminal dashboard for the lock server.

It is just another client: it connects over TCP, sends STATUS every
--interval seconds and redraws the screen with the server's real state:
clients, locks, FIFO wait queues, the wait-for graph, the cycle check, the
most recent deadlock, and a feed of changes between refreshes.

    python3 scripts/dashboard.py                      # 127.0.0.1:5050, refresh 0.5 s
    python3 scripts/dashboard.py --port 6000 --interval 0.2
    python3 scripts/dashboard.py --once               # print one snapshot and exit

Run it in its own terminal next to the server and clients. If the server is
not running (or restarts) the dashboard keeps retrying. Ctrl+C quits.

Note: the event feed is derived by comparing successive snapshots, so a
change that starts and ends between two refreshes is not shown individually
(the deadlock counter and the LAST DEADLOCK panel still capture deadlocks).
"""

import argparse
import re
import select
import signal
import socket
import sys
import time
from collections import deque


class Style:
    def __init__(self, color, ascii_only):
        c = (lambda code: f"\033[{code}m") if color else (lambda code: "")
        self.reset, self.bold, self.dim = c(0), c(1), c(2)
        self.red, self.green, self.yellow = c(31), c(32), c(33)
        self.blue, self.magenta, self.cyan = c(34), c(35), c(36)
        if ascii_only:
            self.arrow, self.edge, self.ok, self.bad, self.hand = "->", "--", "OK", "!!", "->"
        else:
            self.arrow, self.edge, self.ok, self.bad, self.hand = "→", "──", "✔", "✖", "⇒"


# --------------------------------------------------------------------------
# Connection
# --------------------------------------------------------------------------
class Connection:
    def __init__(self, host, port):
        self.sock = socket.create_connection((host, port), timeout=3)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = b""
        welcome = self._line()
        m = re.search(r"client=(\d+)", welcome)
        if not m:
            raise ConnectionError(f"unexpected greeting {welcome!r}")
        self.id = int(m.group(1))
        self.request("NAME dashboard")

    def _line(self):
        while b"\n" not in self.buf:
            ready, _, _ = select.select([self.sock], [], [], 3)
            if not ready:
                raise ConnectionError("server did not answer")
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("server closed the connection")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\n", 1)
        return line.decode(errors="replace")

    def request(self, command):
        """Send a command, return its reply lines (EVENT lines are skipped)."""
        self.sock.sendall((command + "\n").encode())
        while True:
            line = self._line()
            if line.startswith("EVENT "):
                continue  # e.g. EVENT SHUTDOWN; the next read will see the close
            m = re.match(r"OK (STATUS|HELP) (\d+)$", line)
            if m:
                return [line] + [self._line() for _ in range(int(m.group(2)))]
            return [line]

    def close(self):
        try:
            self.sock.sendall(b"QUIT\n")
        except OSError:
            pass
        self.sock.close()


def kv(text):
    return dict(p.split("=", 1) for p in text.split() if "=" in p)


def parse_status(lines):
    st = {"server": {}, "clients": {}, "locks": {}, "edges": [], "cycle": None, "last": None,
          "prediction": None, "last_prediction": None}
    for line in lines[1:]:
        kind, _, rest = line.partition(" ")
        if kind == "server":
            st["server"] = kv(rest)
        elif kind == "client":
            d = kv(rest)
            st["clients"][int(d["id"])] = {
                "name": "" if d["name"] == "-" else d["name"],
                "held": [] if d["held"] == "-" else d["held"].split(","),
                "waiting": None if d["waiting"] == "-" else d["waiting"],
                "recovered": d.get("state") == "recovered",
            }
        elif kind == "lock":
            d = kv(rest)
            st["locks"][d["name"]] = {
                "owner": int(d["owner"]),
                "held_ms": int(d.get("held_ms", 0)),
                "queue": [] if d["queue"] == "-" else [int(x) for x in d["queue"].split(",")],
            }
        elif kind == "edge":
            d = kv(rest)
            st["edges"].append((int(d["from"]), int(d["to"]), d["resource"]))
        elif kind == "cycle":
            st["cycle"] = None if rest == "none" else rest.replace("detected path=", "")
        elif kind == "last_deadlock" and rest != "none":
            st["last"] = kv(rest)
        elif kind == "prediction":
            st["prediction"] = kv(rest)
        elif kind == "last_prediction" and rest != "none":
            st["last_prediction"] = kv(rest)
    return st


# --------------------------------------------------------------------------
# Change feed
# --------------------------------------------------------------------------
def label(st, cid):
    c = st["clients"].get(cid)
    return f"{cid} ({c['name']})" if c and c["name"] else str(cid)


def diff(old, new, me):
    """Describe what changed between two snapshots."""
    out = []
    for cid in sorted(set(new["clients"]) - set(old["clients"]) - {me}):
        out.append(("info", f"client {label(new, cid)} connected"))
    for cid in sorted(set(old["clients"]) - set(new["clients"]) - {me}):
        held = old["clients"][cid]["held"]
        if old["clients"][cid]["recovered"]:
            heir = {new["locks"][r]["owner"] for r in held if r in new["locks"]}
            heir = [h for h in heir if h in new["clients"] and not new["clients"][h]["recovered"]]
            if held and all(new["locks"].get(r, {}).get("owner") in heir for r in held) and len(heir) == 1:
                out.append(("ok", f"client {label(new, heir[0])} RESUMED recovered session {label(old, cid)}: "
                                  f"got back {', '.join(held)}"))
            else:
                out.append(("warn", f"recovered session {label(old, cid)} did not RESUME in time; "
                                    f"{', '.join(held) or 'nothing'} released"))
            continue
        extra = f", its locks {', '.join(held)} released by cleanup" if held else ""
        out.append(("warn", f"client {label(old, cid)} disconnected{extra}"))
    for name in sorted(set(new["locks"]) | set(old["locks"])):
        o, n = old["locks"].get(name), new["locks"].get(name)
        if n and not o:
            out.append(("ok", f"{label(new, n['owner'])} acquired {name}"))
        elif o and not n:
            out.append(("info", f"{name} released, now free"))
        elif o and n and o["owner"] != n["owner"]:
            out.append(("ok", f"{name} handed over: {label(old, o['owner'])} => {label(new, n['owner'])}"))
        if o and n:
            for cid in n["queue"]:
                if cid not in o["queue"]:
                    out.append(("info", f"{label(new, cid)} waiting for {name} (position {n['queue'].index(cid) + 1})"))
        elif n:
            for cid in n["queue"]:
                out.append(("info", f"{label(new, cid)} waiting for {name}"))
    old_dl = int(old["server"].get("deadlocks_detected", 0))
    new_dl = int(new["server"].get("deadlocks_detected", 0))
    if new_dl > old_dl and new["last"]:
        last = new["last"]
        out.append(("bad", f"DEADLOCK detected and resolved: {last['path']}, victim {last['victim']} "
                           f"(request for {last['resource']} aborted)"))
    return out


# --------------------------------------------------------------------------
# Rendering
# --------------------------------------------------------------------------
def fmt_ms(ms):
    return f"{ms / 1000:.1f} s" if ms >= 1000 else f"{ms} ms"


def render(st, me, args, s, events, error=None):
    rows = []
    title = f"{s.bold}{s.cyan}Distributed Lock Manager - live dashboard{s.reset}"
    rows.append(f"{title}   {args.host}:{args.port}   refresh {args.interval}s   {time.strftime('%H:%M:%S')}")
    rows.append("")
    if error:
        rows.append(f"{s.red}{s.bold}server unreachable:{s.reset} {error}")
        rows.append(f"{s.dim}retrying every second... start it with ./bin/lock_server --port {args.port}{s.reset}")
        rows.append("")
        if st is None:
            return rows
        rows.append(f"{s.dim}last known state:{s.reset}")

    sv = st["server"]
    shown_clients = {cid: c for cid, c in st["clients"].items() if cid != me}
    det = sv.get("detection", "?").upper()
    det_col = s.green if det == "ON" else s.yellow
    rows.append(
        f"{s.bold}SERVER{s.reset}  uptime {sv.get('uptime_s', '?')}s | clients {len(shown_clients)} | "
        f"locks held {sv.get('locks_held', '?')} | waiting {sv.get('waiting', '?')} | grants {sv.get('grants', '?')} | "
        f"{s.red if sv.get('deadlocks_detected', '0') != '0' else ''}deadlocks {sv.get('deadlocks_detected', '?')}{s.reset} | "
        f"aborted {sv.get('requests_aborted', '?')} | detection {det_col}{det}{s.reset}")
    if sv.get("persistence") == "on":
        recovering = int(sv.get("recovering", "0"))
        line = (f"{s.bold}CRASH RECOVERY{s.reset}  journal {s.green}ON{s.reset} | server epoch "
                f"{sv.get('epoch', '?')} (restarts survived: {max(0, int(sv.get('epoch', '1')) - 1)})")
        if recovering:
            line += (f" | {s.yellow}{s.bold}{recovering} recovered session(s) waiting for RESUME{s.reset}")
        rows.append(line)
    elif "persistence" in sv:
        rows.append(f"{s.bold}CRASH RECOVERY{s.reset}  {s.dim}off (start the server with --state-dir){s.reset}")
    rows.append("")

    rows.append(f"{s.bold}CLIENTS{s.reset}  {s.dim}(this dashboard is client {me}, not listed){s.reset}")
    rows.append(f"{s.dim}  {'ID':<5}{'NAME':<14}{'HOLDS':<26}WAITING FOR{s.reset}")
    if not shown_clients:
        rows.append(f"  {s.dim}(no clients connected){s.reset}")
    for cid, c in sorted(shown_clients.items()):
        holds = ", ".join(c["held"]) or "-"
        waiting = f"{s.yellow}{c['waiting']} (queued){s.reset}" if c["waiting"] else "-"
        if c["recovered"]:
            waiting = f"{s.yellow}(recovered after crash, awaiting RESUME){s.reset}"
        rows.append(f"  {cid:<5}{(c['name'] or '-'):<14}{s.green}{holds:<26}{s.reset}{waiting}")
    rows.append("")

    rows.append(f"{s.bold}LOCKS{s.reset}")
    rows.append(f"{s.dim}  {'LOCK':<16}{'OWNER':<16}{'HELD FOR':<11}WAIT QUEUE (FIFO, first in line on the left){s.reset}")
    if not st["locks"]:
        rows.append(f"  {s.dim}(no locks held){s.reset}")
    for name, l in sorted(st["locks"].items()):
        queue = f" {s.arrow} ".join(label(st, q) for q in l["queue"]) or "-"
        rows.append(f"  {s.bold}{name:<16}{s.reset}{s.green}{label(st, l['owner']):<16}{s.reset}"
                    f"{fmt_ms(l['held_ms']):<11}{s.yellow if l['queue'] else ''}{queue}{s.reset}")
    rows.append("")

    rows.append(f"{s.bold}WAIT-FOR GRAPH{s.reset}  {s.dim}(edge A {s.arrow} B: A waits for a lock that B holds){s.reset}")
    if not st["edges"]:
        rows.append(f"  {s.dim}(no edges: nobody is waiting){s.reset}")
    for frm, to, res in st["edges"]:
        rows.append(f"  {label(st, frm)} {s.edge}waits for {res}{s.edge}{s.arrow} {label(st, to)}")
    if st["cycle"]:
        rows.append(f"  {s.red}{s.bold}{s.bad} CYCLE (DEADLOCK) present: {st['cycle']}{s.reset}")
        if det != "ON":
            rows.append(f"  {s.dim}detection is OFF, so nobody will break it{s.reset}")
    else:
        rows.append(f"  {s.green}{s.ok} cycle check: no cycle{s.reset}")
    rows.append("")

    pr = st.get("prediction")
    if pr:
        rows.append(f"{s.bold}DEADLOCK PREDICTION{s.reset}  mode {pr.get('mode', '?').upper()} | learned lock orders "
                    f"{pr.get('order_edges', '?')} | potential deadlocks {pr.get('potential_deadlocks', '?')} | "
                    f"refused {pr.get('refused', '?')}")
        lp = st.get("last_prediction")
        if lp:
            act = "REFUSED" if lp.get("action") == "refused" else "warned"
            rows.append(f"  {s.yellow}{lp['client']} used order {lp['order']}, opposite of learned {lp['conflicts']}: "
                        f"{act}{s.reset} ({fmt_ms(int(lp['age_ms']))} ago)")
        rows.append("")

    rows.append(f"{s.bold}LAST DEADLOCK{s.reset}")
    last = st["last"]
    if last:
        rows.append(f"  {s.red}{last['path']}{s.reset}")
        rows.append(f"  victim {s.bold}{last['victim']}{s.reset}: its request for {last['resource']} was aborted "
                    f"({fmt_ms(int(last['age_ms']))} ago); it kept the locks it already held")
    else:
        rows.append(f"  {s.dim}(none since the server started){s.reset}")
    rows.append("")

    rows.append(f"{s.bold}RECENT CHANGES{s.reset}  {s.dim}(seen between refreshes){s.reset}")
    if not events:
        rows.append(f"  {s.dim}(nothing yet){s.reset}")
    colors = {"ok": s.green, "info": "", "warn": s.yellow, "bad": s.red + s.bold}
    for stamp, kind, text in list(events)[-args.events:]:
        rows.append(f"  {s.dim}{stamp}{s.reset}  {colors[kind]}{text}{s.reset}")
    return rows


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=5050)
    ap.add_argument("--interval", type=float, default=0.5, help="seconds between refreshes")
    ap.add_argument("--events", type=int, default=10, help="number of recent changes to show")
    ap.add_argument("--once", action="store_true", help="print one snapshot and exit")
    ap.add_argument("--no-color", action="store_true")
    ap.add_argument("--ascii", action="store_true", help="avoid Unicode arrows/symbols")
    args = ap.parse_args()

    tty = sys.stdout.isatty()
    s = Style(color=tty and not args.no_color and not args.once, ascii_only=args.ascii)

    if args.once:
        try:
            conn = Connection(args.host, args.port)
            st = parse_status(conn.request("STATUS"))
            conn.close()
        except OSError as e:
            sys.exit(f"cannot reach lock server at {args.host}:{args.port}: {e}")
        print("\n".join(render(st, conn.id, args, s, [])))
        return

    # Ctrl+C and `kill` both end the loop through KeyboardInterrupt, so the
    # terminal is always restored (even if SIGINT was inherited as ignored).
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, signal.default_int_handler)

    events = deque(maxlen=200)
    conn, prev, error = None, None, None
    if tty:
        sys.stdout.write("\033[?1049h\033[?25l")  # alternate screen, hide cursor
    try:
        while True:
            try:
                if conn is None:
                    conn = Connection(args.host, args.port)
                    events.append((time.strftime("%H:%M:%S"), "info",
                                   f"dashboard connected to {args.host}:{args.port}"))
                    prev = None
                st = parse_status(conn.request("STATUS"))
                if prev is not None:
                    for kind, text in diff(prev, st, conn.id):
                        events.append((time.strftime("%H:%M:%S"), kind, text))
                prev, error = st, None
            except OSError as e:  # ConnectionError is an OSError
                if conn is not None:
                    events.append((time.strftime("%H:%M:%S"), "warn", f"lost connection to server ({e})"))
                    try:
                        conn.sock.close()
                    except OSError:
                        pass
                conn, error = None, str(e) or type(e).__name__
            frame = render(prev, conn.id if conn else -1, args, s, events, error)
            if tty:
                # Redraw in place: cursor home, clear, draw the whole frame at once.
                sys.stdout.write("\033[H\033[J" + "\n".join(frame) + f"\n\n{s.dim}Ctrl+C to quit{s.reset}")
            else:
                sys.stdout.write("\n".join(frame) + "\n" + "-" * 60 + "\n")
            sys.stdout.flush()
            time.sleep(args.interval if error is None else 1.0)
    except KeyboardInterrupt:
        pass
    finally:
        if tty:
            sys.stdout.write("\033[?25h\033[?1049l")
            sys.stdout.flush()
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    main()

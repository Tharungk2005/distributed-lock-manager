# Demonstration Guide

Two ways to demo: the **scripted demo**, which is reliable and repeatable, and a **live multi-terminal
demo**, which is more convincing if the professor wants to type commands. Both use the same real
binaries. Total time: about 5–8 minutes.

## 0. Before the viva (2 minutes)

On Windows, open the **Ubuntu** app (or PowerShell → `wsl`). Then:

```bash
cd distributed-lock-manager
make                  # prints "Nothing to be done" if already built
pkill lock_server     # make sure no old server holds port 5050 (no output = fine)
make test             # optional confidence check (~1 min): expect 24/24 and 31/31 passed
```

Increase the terminal font size. Open these files in VS Code: `src/lock_manager.cpp` (functions
`lock`, `releaseLocked`, `detectAndRecoverLocked`, `disconnectClient`), `src/wait_for_graph.cpp`,
`results/BENCHMARK.md`, and `results/latency_vs_clients.png`.

## 0.5 Live dashboard (recommended: keep it visible during the whole demo)

Open a **second** Ubuntu terminal, `cd` into the project, and run:

```bash
python3 scripts/dashboard.py --port 5050
```

It is just another TCP client. It sends `STATUS` every 0.5 s and redraws the screen with the real
server state:

* **SERVER**: uptime, client count, locks held, waiting, grants, deadlocks, aborted, detection on/off
* **CLIENTS**: who holds what, who is queued for what
* **LOCKS**: owner, how long held, FIFO wait queue
* **WAIT-FOR GRAPH**: every edge `A ──waits for X──→ B`, plus the cycle check (red if a cycle exists)
* **LAST DEADLOCK**: the cycle that was detected, and the victim whose request was aborted
* **RECENT CHANGES**: acquisitions, queueing, hand-offs, disconnects, deadlocks

If the server is not running, or restarts between demo scenarios, the dashboard shows "server unreachable"
and reconnects by itself. Ctrl+C quits. Options: `--interval 0.2` (faster), `--ascii` (if the arrows
show as garbage), `--no-color`, `--once` (print one snapshot).

To show a deadlock that stays visible (red cycle), start the server with `--no-deadlock-detection`.
With detection ON, the deadlock is resolved within microseconds, and it appears in **LAST DEADLOCK** and in
**RECENT CHANGES**.

Setup for the viva: **left** terminal `bash scripts/demo.sh all --step`, **right** terminal the dashboard.

**Note:** the dashboard is also a client, so while it is open the client *numbers* can shift. For example, A may be
`client 2` instead of `client 1`, and logs then show `2(A)`. This is normal. Read the names in brackets.

## 1. Scripted demo

```bash
bash scripts/demo.sh all              # runs DEMO 1-6 by itself (~3-4 minutes)
bash scripts/demo.sh recovery --step  # DEMO 5 only: the SERVER crashes and recovers
bash scripts/demo.sh predict --step   # DEMO 6 only: THE NOVELTY - deadlock prediction
bash scripts/demo.sh deadlock --step  # pauses before every step: press Enter while you explain
```

Scenarios: `basic`, `deadlock`, `crash`, `status`, `recovery`, `predict`, `all`. Optional: `PORT=6000` (if 5050 is busy),
`DELAY=2` (slower automatic pace).

Colours: **purple `[SERVER]`** = server log, **green `[A]`**, **blue `[B]`**, **yellow `[C]`** = the three client
processes. `->` is a command the client sent; `<-` is the server's reply; `***` is an asynchronous event.

### What you will see (real output, abbreviated)

**DEMO 2: deadlock**

```
[A] -> LOCK X
[A] <- OK GRANTED X   (you now hold lock 'X')
[B] -> LOCK Y
[B] <- OK GRANTED Y   (you now hold lock 'Y')
[A] -> LOCK Y
[A] <- OK QUEUED Y owner=2 position=1
[B] -> LOCK X
[B] <- OK QUEUED X owner=1 position=1
[B] *** EVENT ABORTED X reason=DEADLOCK cycle=1(A)-[Y]->2(B)-[X]->1(A)
    [SERVER] ... [WARN] DEADLOCK detected! cycle: 1(A) --waits for Y--> 2(B) --waits for X--> 1(A)
    [SERVER] ... [WARN]   wait-for graph: 2(B) -> 1(A) [X]; 1(A) -> 2(B) [Y]
    [SERVER] ... [WARN]   RECOVERY: aborted request #2 of client 2(B) for lock X (youngest request in the cycle); client 2(B) keeps its locks [Y]
    [SERVER] ... [INFO]   wait-for graph after recovery: 1(A) -> 2(B) [Y]  => no cycle, deadlock resolved
[B] -> UNLOCKALL
    [SERVER] ... [INFO] Lock Y granted to client 1(A) (waited 5104 ms, FIFO queue now 0)
[A] *** EVENT GRANTED Y waited_ms=5104
```

Server log lines and client lines come from different processes, so the order in which they reach the
terminal can vary slightly. Each process's own lines are always in order.

**DEMO 3: crash**

```
>>> kill -9 482   (client A crashes: no QUIT, no UNLOCK)
    [SERVER] ... Client 1 disconnected: connection closed by peer (EOF)
    [SERVER] ... Cleanup for client 1(A): holds [X], waiting for nothing
    [SERVER] ...   cleanup: releasing lock X held by disconnected client 1(A)
    [SERVER] ... Lock X granted to client 2(B) (waited 2156 ms, FIFO queue now 1)
[B] *** EVENT GRANTED X waited_ms=2156
>>> kill -9 498   (client C crashes: no QUIT, no UNLOCK)
    [SERVER] ...   cleanup: removed pending request of client 3(C) from the queue of lock X
```

## 2. Live multi-terminal demo (the professor can type)

Open 3–4 Ubuntu terminals, `cd` into the project in each, then:

**Terminal 1: server**
```bash
./bin/lock_server --port 5050
```

**Terminal 2: client A**, **Terminal 3: client B** (**Terminal 4: client C** for the queue demo)
```bash
./bin/lock_client --host 127.0.0.1 --port 5050 --name A
./bin/lock_client --host 127.0.0.1 --port 5050 --name B
```

### Demo 1: exclusive lock and hand-off
| Terminal | Type | Expect |
|---|---|---|
| A | `LOCK X` | `OK GRANTED X` |
| B | `LOCK X` | `OK QUEUED X owner=1 position=1` (the prompt returns at once: B is not blocked) |
| B | `UNLOCK X` | `ERR NOT_OWNER X owner=1` |
| B | `STATUS` | `lock name=X owner=1 ... queue=2`, `edge from=2 to=1 resource=X` |
| A | `UNLOCK X` | A: `OK RELEASED X`; B: `*** EVENT GRANTED X waited_ms=...` appears by itself |

### Demo 2: deadlock
| Terminal | Type | Expect |
|---|---|---|
| A | `UNLOCKALL` (clean start) / `LOCK X` | `OK GRANTED X` |
| B | `UNLOCKALL` / `LOCK Y` | `OK GRANTED Y` |
| A | `LOCK Y` | `OK QUEUED Y owner=2 position=1` |
| B | `LOCK X` | `OK QUEUED X ...` then `*** EVENT ABORTED X reason=DEADLOCK cycle=...`; server log shows DEADLOCK / RECOVERY |
| B | `STATUS` | `cycle none`; B `held=Y waiting=-`; A `waiting=Y` |
| B | `UNLOCKALL` | A gets `*** EVENT GRANTED Y` |

Control experiment (optional): restart the server with `--no-deadlock-detection` and repeat. Nothing is
aborted, and `STATUS` shows `cycle detected path=...`, which shows that the detector is what resolves the deadlock.

### Demo 3: crash
| Terminal | Action | Expect |
|---|---|---|
| A | `LOCK X` | granted |
| B | `LOCK X` | queued |
| any other terminal | `kill -9 <PID>`, where PID is shown in A's first line: `[A] connected to 127.0.0.1:5050 as client id 1 (process id 4821)` | server: `Client 1 disconnected: connection closed by peer (EOF)`, `cleanup: releasing lock X`, `Lock X granted to client 2(B)`; B: `*** EVENT GRANTED X` |

### Demo 4: status and performance
* any client: `STATUS`
* stop the server (Ctrl+C: it logs a graceful shutdown and connected clients print `EVENT SHUTDOWN`), then:
```bash
./bin/lock_server --port 5050 --log-level error &
./bin/lock_bench --port 5050 --mode uncontended --clients 4 --ops 1000 --header
./bin/lock_bench --port 5050 --mode contended   --clients 4 --ops 300  --header
./bin/lock_bench --port 5050 --mode deadlock    --ops 200 --header
kill %1
```
or show the saved graphs in `results/` and the full benchmark (`python3 scripts/run_benchmark.py --quick`,
~10 s).

### Demo 5: server crash and recovery (by hand)
**Terminal 1**, the server with a journal and a 20 s grace period (enough time to type):
```bash
./bin/lock_server --port 5050 --state-dir state --recovery-grace-ms 20000
```
**Terminal 2**: `./bin/lock_client --port 5050 --name A --reconnect` · **Terminal 3**: `./bin/lock_client --port 5050 --name B`

| Terminal | Action | Expect |
|---|---|---|
| A | `LOCK X` | `OK GRANTED X` |
| B | `LOCK Y` | `OK GRANTED Y` |
| 4 (any) | `cat state/dlm.journal` | `E 1 *...`, `G X <A's session> *...`, `G Y <B's session> *...` |
| 1 | press **Ctrl+\\** (SIGQUIT kills the server without cleanup), or `pkill -9 lock_server` from another terminal | A: `*** connection ... lost. Reconnecting ... (you held: X)`; B exits |
| 1 | start the server again with the **same** command | server log: `replayed ... 2 lock(s) were held`, `Recovered session 1(A) ... owns [X]`, `Recovered session 2(B) ... owns [Y]` |
| A | (automatic) | `*** reconnected ...`, `OK RESUMED session=... locks=X`, `*** crash recovery worked: you still own X` |
| new client C | `TRYLOCK Y` then `LOCK Y` | `ERR BUSY Y` (reserved for B), then `OK QUEUED Y` |
| (wait 20 s) | – | server: `Grace period over: recovered session 2(B) did not RESUME`; C: `*** EVENT GRANTED Y` |
| A | `STATUS` | `persistence=on epoch=2 recovering=0`; X owned by A |

The dashboard shows this live: a `CRASH RECOVERY` line with the epoch and the sessions still waiting for `RESUME`,
and the recovered sessions marked `(recovered after crash, awaiting RESUME)`.

### Demo 6: deadlock prediction (THE NOVELTY, by hand)
Start the server normally (`./bin/lock_server --port 5050`; prediction is in `warn` mode by default), then clients A and B.

| Terminal | Type | Expect |
|---|---|---|
| A | `LOCK X`, `LOCK Y`, `UNLOCKALL` | granted; the server learns the order X -> Y |
| B | `LOCK Y` | `OK GRANTED Y` |
| B | `LOCK X` | `*** EVENT WARNING POTENTIAL_DEADLOCK order=Y->X conflicts=X->Y`, then `OK GRANTED X`. Server log: `POTENTIAL DEADLOCK predicted: client 2(B) locks in the order Y->X but client 1(A) locked in the order X->Y` |
| B | `STATUS` | `prediction mode=warn order_edges=2 potential_deadlocks=1 refused=0`; `deadlocks_detected=0` (nothing deadlocked, the risk was predicted) |

Prevent mode: restart with `./bin/lock_server --port 5050 --deadlock-prediction prevent`.

| Terminal | Type | Expect |
|---|---|---|
| A | `LOCK X` | granted |
| B | `LOCK Y` | granted |
| A | `LOCK Y` | `OK QUEUED Y` (the server learns X -> Y) |
| B | `LOCK X` | `ERR ORDER_VIOLATION X order=Y->X conflicts=X->Y hint=release_Y_first`: refused **instead of** a deadlock |
| B | `UNLOCK Y` | A gets `*** EVENT GRANTED Y`. No deadlock, no victim |

What to say: "Detection only reacts after the deadlock. My server learns the lock order and predicts it before it happens. In prevent mode the deadlock can never form. In my experiment (`python3 scripts/run_prediction_eval.py`), 114 deadlocks per run became 0, with about 10 % more throughput."

Useful client-only commands: `WAIT` blocks until your queued LOCK is granted or aborted. `SLEEP 1000` pauses.
`HELP` lists everything.

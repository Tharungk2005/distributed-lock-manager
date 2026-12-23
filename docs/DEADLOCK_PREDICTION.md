# Deadlock Prediction by Lock-Order Learning (the novelty)

## 1. The gap

Existing approaches handle client deadlocks in three ways:

| Approach | Example | Problem |
|---|---|---|
| Ignore them | Chubby, ZooKeeper lock recipes | the application must never deadlock; nothing checks it |
| Avoidance | Banker's algorithm | every client must declare its maximum needs in advance, which a lock service never knows |
| Detection + recovery | databases, **this project until now** | acts only **after** the deadlock happened: a victim's work is thrown away. A risky lock order that has not deadlocked *yet* is never reported |

Learning lock orders at run time is known *inside one operating-system kernel* (Linux "lockdep",
for kernel threads). This project applies the idea to a **network lock service across independent
processes**. It combines it with the existing wait-for-graph detection and journal-based crash
recovery, and **measures** the result against detection alone.

## 2. The idea

A deadlock needs a circle of "hold one lock, wait for the next" steps. So whenever a client that
already **holds X** asks for **Y**, the server learns the **order X → Y**. It keeps these orders in
a second graph, the **lock-order graph**, whose nodes are *locks* (in the wait-for graph they are
*clients*).

Before learning a new order X → Y, the server searches the lock-order graph for an existing path
**Y → … → X** (breadth-first search). If one exists, some client once went the opposite way. If
both run at the same time they can deadlock, **even if it has never happened**.

| Mode (`--deadlock-prediction`) | What happens on a conflict |
|---|---|
| `off` | nothing (detection + recovery only, as before) |
| `warn` (default) | the client receives `EVENT WARNING POTENTIAL_DEADLOCK order=Y->X conflicts=X->Y` and the server logs `POTENTIAL DEADLOCK predicted ...`. Each conflict is reported once |
| `prevent` | the request is refused with `ERR ORDER_VIOLATION X order=Y->X conflicts=X->Y hint=release_Y_first`. The order learned first becomes a rule, so the lock-order graph never gets a cycle and **no deadlock can form** |

* `TRYLOCK` is not learned from: a request that never waits cannot cause a deadlock.
* Detection and recovery stay switched on as a safety net in every mode.
* Code: `LockManager::checkLockOrderLocked()` and `orderPathLocked()` in `src/lock_manager.cpp`,
  called from `lock()` before the request is granted or queued.
* STATUS shows `prediction mode=... order_edges=... potential_deadlocks=... refused=...` and the
  last prediction. The dashboard shows a `DEADLOCK PREDICTION` panel.

**Why prevent mode can never deadlock.** A deadlock among clients is a cycle in the wait-for graph.
Every wait edge "client c waits for Y while holding X" corresponds to the order edge X → Y. In
prevent mode an order edge is only added if it does not close a cycle in the lock-order graph, so
the order graph stays acyclic. A wait-for cycle would map to an order cycle, so none can exist.
This is the classic "lock hierarchy" deadlock-prevention rule. Here the hierarchy is **learned
automatically** from the clients' first behaviour, instead of being written by a programmer.

**Cost.** One breadth-first search over the lock-order graph per LOCK by a client that already
holds locks: O(L + E) for L locks and E learned orders. Nothing is added to UNLOCK or TRYLOCK.

## 3. Results (`python3 scripts/run_prediction_eval.py`, real runs)

All numbers are in [`results/prediction_eval.md`](../results/prediction_eval.md) and the graph
`results/prediction_eval.png`.

**Experiment 1: heavy contention.** 6 clients, 4 locks, 60 rounds each, 2 random locks in random
order per round, held 2 ms. 5 seeds per mode, medians:

| Mode | Rounds/s | Deadlocks that happened | Requests aborted (wasted work) | Refused + re-ordered |
|---|---:|---:|---:|---:|
| detection only (`off`) | 330.0 | 114 | 114 | 0 |
| `warn` | 315.6 | 129 | 129 | 0 |
| `prevent` | **361.7** | **0** | **0** | 178 |

Prevent mode removed **every** deadlock and every aborted request, and was **about 10 % faster**:
re-ordering a request is cheaper than aborting a victim and retrying. Warn mode only reports
problems, so it changes nothing under this load. The first deadlock follows the first warning
within milliseconds.

**Experiment 2: low contention** (2 clients, 6 locks, locks held 0.2 ms, warn mode, 5 seeds). In
**4 of 5 runs no deadlock happened at all, yet the server predicted the risk** (23–27 warnings per
run). Detection alone reports nothing for those runs: the bug would stay hidden until it deadlocks
in production.

**Limits (say these honestly).**
* Warnings can be "false positives": two orders may never run at the same time in practice (e.g. one
  program runs only at night). Like lockdep, the server reports the *possibility*.
* In prevent mode the **first** order seen wins, even if the programmer intended the other one.
* Prediction only sees locks requested through this server, and only patterns that actually
  occurred.

## 4. Tests

| Test | Proves |
|---|---|
| unit `prediction: opposite lock orders warned before any deadlock` | X→Y then Y→X at different times gives exactly one warning; 0 deadlocks detected |
| unit `prediction: 3-lock order cycle X->Y->Z->X is predicted` | longer cycles across three clients: `conflicts=X->Y->Z` |
| unit `prediction: prevent mode refuses the cycle-closing request` | `ERR ORDER_VIOLATION`, not queued, no victim, invariants hold |
| unit `prediction: off mode and TRYLOCK learn nothing` | modes and the TRYLOCK rule |
| e2e **Q** | real server: warning event, log line, STATUS counters, `deadlocks_detected=0` |
| e2e **Q2** | prevent mode: the classic A:X→Y / B:Y→X scenario is refused, no cycle ever forms, A proceeds |
| e2e **Q3** | 6 clients, random orders, prevent mode: 0 deadlocks, 0 aborts, all 150 rounds complete |

Demo: `bash scripts/demo.sh predict --step`.

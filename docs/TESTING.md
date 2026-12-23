# Testing

Three layers of automated tests, plus a sanitizer run.

| Layer | File | What it exercises | Command |
|---|---|---|---|
| Unit tests (C++) | `tests/unit_tests.cpp` | `WaitForGraph`, `LockManager`, protocol parser, with no network | `make unit` |
| End-to-end tests (Python) | `tests/run_tests.py` | real `lock_server` processes + real TCP clients (Python sockets and the real `lock_client` binary) | `make e2e` |
| Race detection | same tests built with `-fsanitize=thread` | data races in every multi-threaded path | `make tsan` |

`make test` runs the unit and end-to-end tests. The latest results are recorded in
[`results/TEST_RESULTS.md`](../results/TEST_RESULTS.md). Each e2e run also writes a machine-generated
report to `results/e2e_last_run.md`.

## How the end-to-end tests stay deterministic

* **Fresh server per test**, started on port 0 (the OS picks a free port). The harness reads the real port from
  the server's first log line, so there are no port collisions and no state leaks between tests.
* **The server runs with `--check-invariants`.** After every state change it verifies the lock table
  (owner ↔ held set consistent, every queue entry matches exactly one pending request, no stale
  waiters, no surviving cycle). Any violation is logged as `INVARIANT VIOLATION`. The runner fails the test if
  that string, or any `[ERROR]`, appears in the server log.
* **The runner synchronises on protocol acknowledgements, not sleeps.** For example, "B is queued" is known
  because B received `OK QUEUED`. "B now owns X" is known because B received `EVENT GRANTED X` and
  `STATUS` agrees.
* **Negative facts** ("B is *not* granted X while A holds it") are checked two ways: by the server's
  own `STATUS` (B is in X's queue, X's owner is A), and by a short bounded wait (≤ 0.5 s) for
  an event that must not arrive.
* **State after a disconnect** is checked by bounded polling of `STATUS` (every 20 ms, up to 5 s). The
  test proceeds as soon as the condition holds.
* **Every test has a timeout** (SIGALRM) and every socket read has a timeout. On failure, the runner prints
  the reason and the path of the server log (`results/server_test_logs/<test>.log`). Server and
  client processes are killed in `finally` blocks, even when a test fails.
* Randomised tests use **fixed seeds**.

## End-to-end test catalogue

| ID | Test | What it proves |
|---|---|---|
| A | startup & connection | server starts; 3 clients get unique ids; PING, HELP, STATUS, NAME work |
| B | exclusive locking | B gets `QUEUED` while A owns X; STATUS shows owner A and queue [B]; `TRYLOCK` → BUSY; after A's UNLOCK, B gets `EVENT GRANTED` |
| C | independent resources | B gets Y immediately while A holds X; no wait edges |
| D | ownership validation | B cannot UNLOCK A's lock; double unlock rejected; re-LOCK rejected (non-re-entrant); rejection is logged |
| E | FIFO queue + CANCEL | 3 waiters are granted strictly in arrival order; a cancelled waiter is never granted |
| F | deadlock detection | A:X, B:Y, A→Y, B→X ⇒ B gets `EVENT ABORTED X reason=DEADLOCK` whose cycle text names both clients and both resources; server log shows `DEADLOCK detected` and `RECOVERY`; counter = 1 |
| G | deadlock recovery | after the abort: no cycle; only edge A→B remains; victim keeps Y; X's queue is empty; victim releases → A granted Y; victim retries and later gets X |
| G2 | 3-client deadlock | A→B→C→A detected; cycle names all three; clients then finish |
| G3 | control experiment | with `--no-deadlock-detection`, the same scenario is **not** resolved; STATUS shows the live cycle. Shows the abort in F/G is caused by the detector |
| H | holder crash | a real `lock_client` process holding X is killed with **SIGKILL**; the server logs the EOF and the cleanup; waiter B gets X |
| I | waiter disconnect | waiters that reset (RST) or close (FIN) disappear from the queue; the remaining waiter gets the lock |
| I2 | disconnect mid-request | 50 connections send `LOCK` and reset immediately; afterwards the table contains only the real holder |
| J | concurrency | 8 clients × 150 LOCK/UNLOCK on 4 shared locks with an independent mutual-exclusion check: no double grant, all 1200 grants complete, table empty at the end |
| J2 | simultaneous requests | 10 clients released by a barrier send `LOCK X` together: exactly one GRANTED, positions 1..9, served in that order |
| K | malformed input | unknown command, missing/extra args, bad names, 65-char name, NUL/0xFF bytes, 300-byte line, 100 KB line with no newline, byte-at-a-time fragments, pipelined commands, CRLF, lower-case, blank lines; another client unaffected throughout |
| K2 | slow consumer | a client that floods requests without reading replies is disconnected; a concurrent client's worst round trip stays < 0.5 s |
| L | shutdown & restart | SIGTERM → client receives `EVENT SHUTDOWN` then EOF; exit code 0; `lock_client` reports "cannot connect" while down; restart on the same port works; lock table is empty (started without `--state-dir`, so nothing is persisted; see P–P5 for crash recovery) |
| L2 | server crash | `kill -9` of the server: a running `lock_client` prints "connection ... lost" and exits with code 3 |
| M | stress | 3000 sequential LOCK/UNLOCK cycles + 2 clients ping-ponging one lock 500 times; grant counter exactly 4001 |
| M2 | randomised deadlock stress | 6 clients take 2 of 3 locks in random order for 40 rounds each; deadlocks really happen; every abort matches a detected deadlock; victims back off and all 240 rounds finish (liveness) |
| O | dashboard | after a deadlock, `scripts/dashboard.py --once` shows the real owners, queue, wait-for edge, `no cycle`, and the resolved cycle with its victim; reports an unreachable server |
| N | real client CLI | scripted `lock_client` session; friendly output; exit code 0; locks released on QUIT |
| P | server crash recovery | server with `--state-dir` is killed with **SIGKILL** while A holds X,Y, B holds Z and waits for X; restart on the same directory: epoch 2, 3 locks recovered, wait queues empty, X is reserved (`TRYLOCK` → BUSY, `LOCK` → queued); `RESUME <A's token>` → `OK RESUMED … locks=X,Y`; A's UNLOCK hands Y to the waiter; a token cannot be resumed twice; ownership checks still apply |
| P2 | grace period | a session that never resumes: its lock is released to the waiter only after the grace period (≥ 1 s of a 1.5 s grace), and a late `RESUME` gets `UNKNOWN_SESSION` |
| P3 | `lock_client --reconnect` | a real client process survives a server `kill -9`, reconnects on its own and still owns X; after a second crash and a restart **without** journal it prints `PERSISTENCE_OFF` and a "could NOT be recovered" warning |
| P4 | journal robustness | a corrupt line (bad CRC) and a torn half-line appended to the journal are discarded, and the valid state is recovered; a second server on the same state directory is refused; after a clean shutdown the next start recovers 0 locks (epoch 3) |
| Q | deadlock prediction (warn) | A takes X→Y, releases; later B takes Y→X: no deadlock, but B gets `EVENT WARNING POTENTIAL_DEADLOCK order=Y->X conflicts=X->Y`; log line; STATUS `potential_deadlocks=1`, `deadlocks_detected=0` |
| Q2 | deadlock prediction (prevent) | classic A:X→Y / B:Y→X scenario: B's `LOCK X` gets `ERR ORDER_VIOLATION`, nothing queued, no cycle ever forms, A proceeds after B releases |
| Q3 | prevent-mode stress | 6 clients, random lock orders, 25 rounds each: 0 deadlocks, 0 aborts, refusals happened, every round completes |
| P5 | RESUME validation | `PERSISTENCE_OFF` without `--state-dir`; `UNKNOWN_SESSION`; `BAD_NAME`; `BAD_ARGS`; `RESUME_NOT_ALLOWED` after taking a lock |

## Unit test catalogue (`bin/unit_tests`)

Graph: acyclic graphs; 2-cycle; 3-cycle reached from a node outside the cycle; self-loop and
separate components; 2000-node chain (acyclic, then closed into a cycle).
Lock manager: FIFO hand-off; ownership/re-entrancy/TRYLOCK/CANCEL rules; 2-way and 3-way deadlock
with youngest-victim choice; detection disabled; disconnect cleanup of holder and waiter (and
idempotence); **20,000 random operations** from many clients with invariants checked after every step
and no surviving cycle; **8 threads** calling TRYLOCK/UNLOCK concurrently with an atomic
mutual-exclusion check. Protocol parser validation.
Crash recovery: CRC-32 line encoding (standard check value, torn/modified lines rejected); journal replay
after a simulated crash with a torn last line and the state-directory lock; periodic compaction with
`fdatasync`; a full LockManager cycle across a crash (restore → reserved locks → RESUME → grace-period
expiry hands the lock to a waiter) with invariants checked; RESUME without persistence.

## ThreadSanitizer

`make tsan` builds every binary with `-fsanitize=thread` into `bin-tsan/` and runs both test suites
against them. TSan reports any unsynchronised concurrent access to the same memory, and a server that
produced a report would exit with code 66, failing the test.

On recent kernels TSan aborts at start-up with `FATAL: ThreadSanitizer: unexpected memory mapping`.
The Makefile therefore runs the tests under `setarch $(uname -m) -R`, which disables address-space
randomisation for that process tree.

## What is NOT tested

* Clients and server on **different machines**. Every test uses the loopback interface. The server can bind
  `0.0.0.0`, but multi-machine operation was not verified.
* Silent network failures (cable pulled, power loss). These cannot be detected without heartbeats, which
  are not implemented.
* A real **power loss** of the server machine. The `--fsync` mode is designed for it (`fdatasync` after each
  record), but the tests only kill the *process* (`SIGKILL`). They cannot cut the power of the test machine.
* Very large client counts (the benchmark goes up to 16, the tests up to 10 simultaneous clients).
* Native Windows. The code uses POSIX sockets and runs on Linux (tested on Ubuntu 24.04 under WSL2).

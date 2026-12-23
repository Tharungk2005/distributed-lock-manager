# Test Results

**Final verification run:** 2026-10-22 (after `make clean && make`), after server crash recovery and deadlock prediction (the novelty) were added; Ubuntu 24.04.4 LTS on WSL2
(kernel 6.6.87.2), g++ 13.3.0, Python 3.12.3, Intel Core Ultra 7 258V (8 logical CPUs).

Raw outputs of this exact run are saved next to this file:
[`unit_tests_output.txt`](unit_tests_output.txt), [`e2e_tests_output.txt`](e2e_tests_output.txt),
[`e2e_last_run.md`](e2e_last_run.md), [`tsan_tests_output.txt`](tsan_tests_output.txt),
[`e2e_tsan_run.md`](e2e_tsan_run.md), [`demo_run_output.txt`](demo_run_output.txt),
[`e2e_repeat_5x.txt`](e2e_repeat_5x.txt), [`build_output.txt`](build_output.txt). Server logs
of each end-to-end test are written to `server_test_logs/`, which the TSan run overwrites last.

## Summary

| Suite | Command | Passed | Failed | Not run |
|---|---|---:|---:|---:|
| Build (`-Wall -Wextra -Wpedantic`) | `make` | 0 warnings, 0 errors | – | – |
| C++ unit tests | `./bin/unit_tests` | **23** (182 checks) | 0 | 0 |
| End-to-end tests | `python3 tests/run_tests.py` | **30** | 0 | 0 |
| End-to-end tests, 5 consecutive runs | (loop, see `e2e_repeat_5x.txt`) | **150** | 0 | 0 |
| Unit tests under ThreadSanitizer | `make tsan` | **23** | 0 | 0 |
| End-to-end tests under ThreadSanitizer | `make tsan` | **30** | 0 | 0 |
| ThreadSanitizer data-race reports | (grep of all output and server logs) | **0 reports** | – | – |
| Scripted demo, all 6 scenarios | `bash scripts/demo.sh all` | completed, exit code 0 | – | – |

Every end-to-end test runs the server with `--check-invariants`. No `INVARIANT VIOLATION` and no
`[ERROR]` line appeared in any server log, and every server still running at the end of a test exited with code 0 on SIGTERM. The test
fails otherwise.

## End-to-end tests (`tests/run_tests.py`)

| ID | Test | Expected behaviour | Actual result | Status |
|---|---|---|---|---|
| A | Startup & connection | 3 clients get distinct ids; PING/HELP/STATUS/NAME work | ids unique, server reports 3 clients, names recorded, connect logged | PASS |
| B | Exclusive locking | B queued while A owns X; B cannot get X until A releases it | `OK QUEUED X owner=A position=1`; no grant in 0.3 s; STATUS owner=A, queue=[B]; TRYLOCK → `ERR BUSY`; after UNLOCK, B got `EVENT GRANTED X` and STATUS shows owner B | PASS |
| C | Independent resources | B gets Y immediately while A holds X | `OK GRANTED Y` in < 0.5 s; no wait edges | PASS |
| D | Ownership validation | B cannot unlock A's lock; no double unlock; not re-entrant | `ERR NOT_OWNER X owner=1`, X still A's; `ERR NOT_HELD`; `ERR ALREADY_OWNER`; rejection logged | PASS |
| E | FIFO wait queue | 3 waiters served in arrival order; cancelled waiter never served | positions 1, 2, 3; grants in order B → C → D; no early grants; E (cancelled) never granted; table empty at end | PASS |
| F | Deadlock detection | A:X, B:Y, A→Y, B→X ⇒ cycle A→B→A detected | B got `EVENT ABORTED X reason=DEADLOCK cycle=1(A)-[Y]->2(B)-[X]->1(A)`; log has `DEADLOCK detected` and `RECOVERY`; counter = 1; A not aborted | PASS |
| G | Deadlock recovery | cycle broken, state consistent, both progress | `cycle none`; only edge A→B; victim keeps Y; X's queue empty; after victim's UNLOCKALL, A granted Y; victim's retry granted after A finished | PASS |
| G2 | 3-way deadlock | A→B→C→A detected and broken | C aborted, cycle text names all 3; afterwards B and A were granted | PASS |
| G3 | Control: detection off | deadlock persists; STATUS shows the cycle | no abort within 0.5 s; `detection=off`; `cycle detected path=...` with both edges; crash of B then let A proceed | PASS |
| H | Holder crash (SIGKILL) | waiter gets the lock after a real `kill -9` | server logged EOF disconnect, `cleanup: releasing lock X ...`, `Lock X granted to client 2(B)`; B got `EVENT GRANTED X`; dead client gone from STATUS | PASS |
| I | Waiter disconnect | RST'd and FIN'd waiters leave the queue | queue became [C] (polled ≤ 5 s); both removals logged; C granted after A's unlock | PASS |
| I2 | Disconnect mid-request ×50 | no stale queue entries or leaked sessions | after 50 LOCK+RST connections: 1 client, X owned by holder, empty queue | PASS |
| J | Concurrency (8 clients × 150 ops, 4 locks) | no double grants; all complete | 1200/1200 grants, 0 mutual-exclusion violations, table empty at end | PASS |
| J2 | 10 simultaneous LOCKs | exactly 1 GRANTED; others positions 1–9, served FIFO | 1 GRANTED, positions {1..9}, grants followed positions | PASS |
| K | Malformed / oversized / fragmented input | errors returned, connection usable, others unaffected | `UNKNOWN_COMMAND`, `BAD_ARGS`×2, `BAD_NAME`×2, `BAD_REQUEST`, `LINE_TOO_LONG` for 300 B and 100 KB lines; byte-by-byte command OK; pipelined + CRLF + lower-case OK; bystander unaffected | PASS |
| K2 | Slow consumer | non-reading client disconnected; others not slowed | flooding client disconnected (logged); concurrent client's worst round trip < 0.5 s | PASS |
| L | Shutdown & restart | clients notified; exit 0; restart on same port; no persisted state | `EVENT SHUTDOWN` then EOF; exit 0; `lock_client` exit 1 "cannot connect" while down; restarted server granted X to a new client | PASS |
| L2 | Server crash | client notices and exits | after `kill -9` of server, `lock_client` printed "connection ... lost", exit code 3 | PASS |
| M | Stress | 3000 sequential cycles + 1000 alternating hand-offs | all succeeded; grant counter exactly 4001 | PASS |
| M2 | Randomised deadlock stress | 6 clients, 2-of-3 locks in random order; all finish | 240/240 rounds completed; 51 deadlocks detected and resolved in this run (70 in the TSan run); aborts = detections | PASS |
| O | Dashboard | `dashboard.py --once` shows real state after a deadlock | output contains both clients, `Y (queued)`, edge A→B on Y, `no cycle`, the resolved cycle path and victim B, `deadlocks 1`; with no server it prints "cannot reach lock server" and exits non-zero | PASS |
| P | Server crash recovery | after SIGKILL of the server and a restart on the same `--state-dir`, locks are recovered, reserved, and returned by RESUME | epoch 2; 3 locks recovered, queues empty; `TRYLOCK X` → `ERR BUSY`, `LOCK Y` queued; `RESUME` → `OK RESUMED … locks=X,Y`; A's UNLOCK granted Y to the waiter; second RESUME of the token → `UNKNOWN_SESSION`; `UNLOCK X` by another client → `NOT_OWNER` | PASS |
| P2 | Grace period | a session that never resumes loses its lock to the waiter only after the grace period | waiter granted X after ≥ 1.0 s of a 1.5 s grace; log `Grace period over`; late RESUME → `UNKNOWN_SESSION`; `recovering=0` | PASS |
| P3 | `lock_client --reconnect` | real client survives a server crash; warns when locks are lost | printed "crash recovery worked: you still own X", UNLOCK/LOCK worked; after a restart without journal printed `ERR PERSISTENCE_OFF` and "could NOT be recovered"; exit 0 | PASS |
| P4 | Journal robustness | torn/corrupt records discarded; shared state dir refused; clean shutdown leaves nothing | log `discarded 2 torn/corrupt record(s)`, only X recovered; second server refused with "already used by another lock_server"; RESUME worked; after SIGTERM the next start recovered 0 locks, epoch 3 | PASS |
| P5 | RESUME validation | every RESUME error path | `PERSISTENCE_OFF`, `UNKNOWN_SESSION`, `BAD_NAME`, `BAD_ARGS`, `RESUME_NOT_ALLOWED` | PASS |
| Q | Deadlock prediction (warn) | opposite orders at different times are flagged although no deadlock happens | B got `EVENT WARNING POTENTIAL_DEADLOCK order=Y->X conflicts=X->Y`; log `POTENTIAL DEADLOCK predicted`; STATUS `potential_deadlocks=1`, `deadlocks_detected=0` | PASS |
| Q2 | Deadlock prediction (prevent) | the classic deadlock is refused before it forms | `ERR ORDER_VIOLATION X order=Y->X conflicts=X->Y`; no cycle, nothing queued, `deadlocks_detected=0`; A granted Y after B released | PASS |
| Q3 | Prevent-mode stress | random orders never deadlock | 6 clients × 25 rounds: 0 deadlocks, 0 aborts, refusals > 0, all rounds completed | PASS |
| N | Real CLI | scripted `lock_client` session produces expected output | exit 0; output contains GRANTED/STATUS/RELEASED/NOT_HELD/UNKNOWN_COMMAND/BYE; locks released on QUIT | PASS |

## C++ unit tests (`bin/unit_tests`)

| Test | Status |
|---|---|
| graph: acyclic graphs have no cycle | PASS |
| graph: 2-node cycle | PASS |
| graph: 3-node cycle reached from a non-cycle node | PASS |
| graph: self loop + separate components | PASS |
| graph: 2000-node chain, then closed into a cycle | PASS |
| lock manager: grant, queue, FIFO hand-off | PASS |
| lock manager: ownership, re-entrancy, TRYLOCK, CANCEL | PASS |
| lock manager: 2-way deadlock detected and recovered | PASS |
| lock manager: 3-way deadlock detected and recovered | PASS |
| lock manager: detection disabled leaves the cycle | PASS |
| lock manager: disconnect cleanup of holder and waiter | PASS |
| lock manager: 20000 random operations keep invariants | PASS |
| lock manager: 8 threads, mutual exclusion holds | PASS |
| protocol: parser validation | PASS |
| journal: CRC-32 line encoding detects torn and corrupt lines | PASS |
| journal: replay after a crash, torn tail ignored, directory lock | PASS |
| journal: periodic compaction keeps the file small (with fdatasync) | PASS |
| recovery: restore, reserved locks, RESUME, grace-period expiry | PASS |
| recovery: RESUME without --state-dir is rejected | PASS |
| prediction: opposite lock orders warned before any deadlock | PASS |
| prediction: 3-lock order cycle X->Y->Z->X is predicted | PASS |
| prediction: prevent mode refuses the cycle-closing request | PASS |
| prediction: off mode and TRYLOCK learn nothing | PASS |

## Bugs found and fixed during testing

| Problem found | Fix |
|---|---|
| Client displayed `EVENT ABORTED` **before** the `OK QUEUED` reply it belonged to, although the server sent them in the right order: the main thread printed replies while the receiver thread printed events | the receiver thread now prints everything in arrival order |
| Synchronous logging inside the lock-manager critical section raised mean LOCK latency from 54 µs to 860 µs (p99 22 ms) when the log was on a slow file system | asynchronous logger thread (now 70 µs with full logging) |
| The "listening on" start-up line was hidden by `--log-level warn`, so scripts waiting for it hung | that line is always printed |
| ThreadSanitizer aborted at start-up ("unexpected memory mapping") on the 6.6 kernel | `make tsan` runs under `setarch -R` |
| Benchmark wall time included TCP connection setup | timing starts when all clients are connected |
| `run_benchmark.py --quick` would overwrite the full results | quick runs write to `results/quick/` |

## Limitations / not tested

* **Multiple machines:** NOT RUN. Every test uses loopback on one machine.
* **Silent client failure** (power loss, network partition): not tested and not detectable by this design (no heartbeats).
* **Power loss of the server machine:** NOT RUN. `--fsync` is designed for it, but the tests can only kill the server *process*.
* **Large scale:** at most 10 simultaneous clients in tests, 16 in the benchmark.
* **Native Windows:** not supported; tested on Linux (WSL2) only.
* Timing-dependent assertions are bounded: K2 requires a worst round trip < 0.5 s, and negative checks wait
  0.1–0.5 s. They passed on every run here but could be sensitive on a heavily loaded machine. Use
  `--timeout-scale` to relax them.

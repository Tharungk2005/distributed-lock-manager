# Distributed Lock Manager over TCP Sockets

**With learned deadlock prediction, wait-for-graph deadlock detection and crash recovery**

![C++17](https://img.shields.io/badge/C%2B%2B-17-blue?logo=cplusplus)
![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20WSL2-lightgrey?logo=linux)
![Unit tests](https://img.shields.io/badge/unit%20tests-24%2F24%20passing-brightgreen)
![E2E tests](https://img.shields.io/badge/end--to--end%20tests-31%2F31%20passing-brightgreen)
![ThreadSanitizer](https://img.shields.io/badge/ThreadSanitizer-0%20data%20races-brightgreen)
![License](https://img.shields.io/badge/license-MIT-green)

A standalone **lock server** written in C++17 that hands out **named exclusive locks** to any number of
**independent client processes** over **POSIX TCP sockets**. An ordinary mutex only works between
threads of one process; this service gives separate processes (or machines) mutual exclusion, and handles
the problems that come with it:

* **Fair waiting**: FIFO wait queues with asynchronous `EVENT GRANTED` notifications, without blocking any server thread.
* **Deadlock detection and recovery**: a wait-for graph spanning all clients, three-colour DFS cycle detection, and a deterministic victim policy (abort the youngest waiting request).
* **Deadlock prediction (the novelty)**: the server *learns the order* in which clients take locks and flags, or refuses, a request that goes against a learned order, before a deadlock has ever happened.
* **Client crash cleanup**: locks and pending requests of disconnected or `kill -9`'d clients are released automatically.
* **Server crash recovery**: a CRC-checked write-ahead journal plus a session-token `RESUME` protocol, so lock ownership survives a `kill -9` of the server itself.

> Built as the course project for **BITE303P Operating Systems Lab** (Fall 2026-27), School of Computer
> Science Engineering and Information Systems, VIT Vellore.

---

## Table of contents

- [Highlights](#highlights)
- [Architecture](#architecture)
- [How it works](#how-it-works)
- [Screenshots](#screenshots)
- [Quick start](#quick-start)
- [Protocol](#protocol)
- [Results](#results)
- [Testing](#testing)
- [Project layout](#project-layout)
- [Documentation](#documentation)
- [Limitations and future work](#limitations-and-future-work)
- [Author](#author)

---

## Highlights

| | |
|---|---|
| Uncontended `LOCK` latency (loopback) | **59.7 µs** median |
| Peak throughput | **~27,700** LOCK+UNLOCK cycles/s (16 clients) |
| Deadlock detected and resolved in | **55.1 µs** median |
| Deadlocks per run, detection only → prevent mode | **114 → 0**, with **~10 % more** throughput |
| Restart after a crash with 50,000 locks held | listening again in **~152 ms** |
| Moving logging out of the critical section | mean latency **−91.9 %** (859.5 µs → 69.8 µs) |

## Architecture

![System architecture](docs/images/architecture.png)

* The **accept loop** (main thread) uses `poll()` on the listening socket and a self-pipe used for shutdown.
* Every client gets a **session** with a **reader thread** (receives and parses commands) and a **writer thread** (sends the replies queued in that session's outbox).
* All lock state lives in the **LockManager**, protected by **one mutex**. No network I/O ever happens while that mutex is held, so a slow client cannot stall the server.
* The **WaitForGraph** module does cycle detection. An **async logger** thread writes the timestamped event log.
* With `--state-dir`, every grant and release is appended to the **write-ahead journal** before the client is told.

Mutexes are always taken in the fixed order *LockManager → sessions map → session outbox* (the logger is
a leaf), so the server cannot deadlock on its own locks.

## How it works

### Lock request, queueing and asynchronous grant

![Lock workflow](docs/images/lock_workflow.png)

A request for a free lock is granted immediately. A request for a busy lock is appended to that lock's
FIFO queue and gets `OK QUEUED`. On release, ownership is handed to the first waiter **in the same
critical section**, so no other client can grab the lock in between, and stale or duplicate grants are impossible.

### Deadlock detection and recovery

![Wait-for graph before and after recovery](docs/images/wait_for_graph_recovery.png)

For every held lock and every waiter in its queue the server adds an edge *waiter → owner*. The graph is
rebuilt from the lock table whenever a request has to wait (the only operation that adds an edge) and is
searched with a **three-colour DFS**: reaching a GRAY node is a back edge, which means a cycle. Because
every lock is a single-instance resource, a cycle means a deadlock and every deadlock shows up as a cycle.

When a cycle is found, the **youngest waiting request** (largest sequence number) is aborted with
`EVENT ABORTED r reason=DEADLOCK cycle=...`, and the graph is checked again until no cycle remains. The
victim keeps the locks it already holds (they are never pre-empted) and is expected to release and retry.
Each client has at most one pending request, so every node has at most one outgoing edge, and detection
is **O(V)** in the number of clients.

<details>
<summary>Flowchart of LOCK handling</summary>

![LOCK flowchart](docs/images/lock_flowchart.jpg)

</details>

### Novelty: deadlock prediction by lock-order learning

![Deadlock prediction](docs/images/deadlock_prediction.png)

Detection only reacts once a cycle exists, and by then a victim's work is lost. A deadlock, however,
comes from a pattern that is visible much earlier: someone holds X while asking for Y, and someone else
holds Y while asking for X.

The server keeps a second graph, the **lock-order graph**, whose nodes are *locks*. When a client that
holds X requests Y, it first runs a BFS for an existing path Y → … → X, then learns the edge X → Y.

* **`warn`** (default): the client gets `EVENT WARNING POTENTIAL_DEADLOCK order=Y->X conflicts=X->Y`, once per conflicting pair, and the request continues.
* **`prevent`**: the request is refused with `ERR ORDER_VIOLATION ... hint=release_Y_first`. Only edges that keep the order graph acyclic are learned, so **a cycle of waiting clients can never form**. This is Havender's lock hierarchy, except the hierarchy is learned at run time instead of designed by hand.
* `TRYLOCK` is not learned from, because a request that never waits cannot take part in a deadlock. Detection stays on as a safety net in every mode.

The idea is similar to the Linux kernel's *lockdep*, which works for threads inside one kernel. Here it is
applied to independent processes that coordinate through a network service.

### Server crash recovery

![Server crash recovery](docs/images/server_crash_recovery.png)

* **Write-ahead rule**: `G <resource> <session>` / `R <resource>` records are appended to `dlm.journal` *before* the reply is queued.
* **Torn writes**: one `write()` per record on an `O_APPEND` file, with a CRC-32 at the end of each line. Replay stops at the first bad checksum.
* **Durability**: a record survives a process crash by default (it is already in the page cache). With `--fsync`, `fdatasync()` runs after every record, so it also survives power loss.
* **Compaction**: a snapshot is written to a temp file, synced and atomically `rename()`d over the journal. An exclusive `flock()` stops two servers from sharing one state directory.
* **Recovery protocol**: each session has a random 64-bit token plus the server epoch. After a restart the recovered locks are **reserved for a grace period** (10 s by default). Clients reconnect and send `RESUME <token>`, and locks that nobody reclaims are handed to their FIFO waiters.

## Screenshots

**Deadlock detected and resolved in a real run.** A holds X, B holds Y, A asks for Y, then B asks for X:

![Deadlock demo](docs/images/demo_deadlock.png)

**Client crash cleanup.** The lock holder is killed with `kill -9`, and X is handed to the first waiter:

![Client crash demo](docs/images/demo_client_crash.png)

**Deadlock prediction.** A warning appears even though no deadlock ever happens, and in prevent mode the request is refused:

![Prediction demo](docs/images/demo_prediction.png)

**Server crash and recovery.** The journal is replayed, and the client reconnects and gets its locks back with `RESUME`:

![Server crash demo](docs/images/demo_server_crash.png)

**Live terminal dashboard.** It shows locks, FIFO queues, the wait-for graph and the last deadlock:

![Dashboard](docs/images/demo_dashboard.png)

## Quick start

Requirements: Linux (tested on **Ubuntu 24.04 under WSL2**), `g++` with C++17, GNU Make, Python 3
(for tests, dashboard and benchmarks), and `matplotlib` for the graphs.

```bash
git clone https://github.com/Tharungk2005/distributed-lock-manager.git
cd distributed-lock-manager
make            # builds bin/lock_server, bin/lock_client, bin/lock_bench, bin/unit_tests
make test       # unit tests + end-to-end tests
```

Run a server and two clients in separate terminals:

```bash
./bin/lock_server --port 5050
./bin/lock_client --host 127.0.0.1 --port 5050 --name A
./bin/lock_client --host 127.0.0.1 --port 5050 --name B
python3 scripts/dashboard.py --port 5050          # optional live dashboard
```

Inside a client, type `LOCK X`, `TRYLOCK Y`, `UNLOCK X`, `UNLOCKALL`, `CANCEL`, `STATUS`, `HELP`, `WAIT`
or `QUIT`. Each client prints its PID on connect, so `kill -9 <pid>` simulates a crash.

### Scripted demos and experiments

| Task | Command |
|---|---|
| All demo scenarios | `bash scripts/demo.sh all` (add `--step` to pause at each step) |
| Deadlock detection and recovery | `bash scripts/demo.sh deadlock --step` |
| Deadlock prediction (novelty) | `bash scripts/demo.sh predict --step` |
| Server crash recovery | `bash scripts/demo.sh recovery --step` |
| Prediction vs detection experiment | `python3 scripts/run_prediction_eval.py` |
| Latency / throughput benchmark + graphs | `python3 scripts/run_benchmark.py && python3 scripts/plot_results.py` |
| Cost of the crash-recovery journal | `python3 scripts/run_persistence_benchmark.py` |
| Tests under ThreadSanitizer | `make tsan` |
| Clean | `make clean` |

### Server crash recovery by hand

```bash
./bin/lock_server --port 5050 --state-dir state            # journal in state/dlm.journal
./bin/lock_client --port 5050 --name A --reconnect         # reconnects and RESUMEs automatically
kill -9 $(pgrep lock_server)                               # crash the server
./bin/lock_server --port 5050 --state-dir state            # restart: locks are recovered
```

### Server options

```
--port N                  TCP port (default 5050; 0 = any free port)
--bind ADDR               bind address (default 0.0.0.0)
--deadlock-prediction M   off | warn | prevent (default warn)
--no-deadlock-detection   disable automatic detection/recovery (STATUS still reports cycles)
--hold-timeout-ms N       release a lock held longer than N ms (client gets EVENT EXPIRED)
--state-dir DIR           journal lock ownership to DIR and survive a server crash
--fsync                   fdatasync() every journal record (survives power loss; much slower)
--recovery-grace-ms N     how long recovered locks wait for RESUME (default 10000)
--check-invariants        verify lock-table consistency after every change (used by tests)
--max-clients N           default 1000
--log-level L             debug | info | warn | error
--log-file PATH           also append the log to a file
```

Client options: `--host H`, `--port N`, `--name LABEL`, `--timeout MS`, `--reconnect`, `--reconnect-timeout MS`.

## Protocol

A newline-framed text protocol over TCP. The receiver rebuilds lines from the byte stream (lines longer
than 256 bytes are rejected), the sender loops until every byte is written, and every command gets
exactly one `OK` / `ERR` line. Asynchronous notifications arrive as `EVENT` lines.

| Command | Purpose | Typical replies |
|---|---|---|
| `LOCK r` | Acquire `r`, or wait in its FIFO queue | `OK GRANTED r` / `OK QUEUED r owner=id position=n`, later `EVENT GRANTED` or `EVENT ABORTED` |
| `TRYLOCK r` | Acquire only if free | `OK GRANTED r` / `ERR BUSY r owner=id` |
| `UNLOCK r` | Release a lock you own | `OK RELEASED r` / `ERR NOT_OWNER` / `ERR NOT_HELD` |
| `UNLOCKALL`, `CANCEL` | Release everything / withdraw the pending request | `OK RELEASED_ALL count=n` / `OK CANCELLED r` |
| `STATUS` | Lock table, queues, wait-for edges, cycle check, last deadlock | `OK STATUS n` + n lines |
| `RESUME token` | Reclaim the locks of a session after a server crash | `OK RESUMED session=... count=n locks=...` / `ERR UNKNOWN_SESSION` |
| `NAME`, `PING`, `HELP`, `QUIT` | Label, liveness, help, close | `OK NAME` / `OK PONG` / `OK HELP n` / `OK BYE` |
| *(prediction)* | `LOCK` against a learned order | `EVENT WARNING POTENTIAL_DEADLOCK ...` (warn) / `ERR ORDER_VIOLATION ...` (prevent) |

Full specification: [docs/PROTOCOL.md](docs/PROTOCOL.md).

## Results

All numbers are from an Intel Core Ultra 7 258V (8 logical CPUs), Ubuntu 24.04 on WSL2, g++ 13.3 `-O2`,
over loopback, with `--log-level error`. Medians of 3 runs unless noted.

### Latency and throughput

| Clients | Uncontended LOCK median / p95 (µs) | Uncontended cycles/s | Contended LOCK median / p95 (µs) | Contended cycles/s |
|---:|---:|---:|---:|---:|
| 1 | 59.7 / 80.1 | 8,300 | 57.8 / 81.9 | 8,171 |
| 2 | 55.5 / 83.2 | 16,404 | 61.0 / 124.3 | 14,925 |
| 4 | 91.4 / 174.7 | 19,932 | 240.1 / 342.4 | 12,319 |
| 8 | 111.4 / 343.0 | 27,166 | 583.9 / 787.8 | 11,800 |
| 16 | 147.0 / 847.3 | 27,665 | 1295.0 / 1662.8 | 11,197 |

<p>
  <img src="results/latency_vs_clients.png" width="49%" alt="Latency vs clients">
  <img src="results/throughput_vs_clients.png" width="49%" alt="Throughput vs clients">
</p>

An uncontended `LOCK` costs only about 10 µs more than a `PING` (49.1 µs), so the cost is mostly the
network round trip and thread wake-up, not the lock table. A single hot lock is a serial bottleneck, at
about 11–12 k cycles/s no matter how many clients compete.

### Deadlock prediction vs detection only

6 clients, 4 locks, 60 rounds per client, two random locks per round taken in random order (median of 5 runs):

| Mode | Rounds/s | Deadlocks | Aborted requests | Refused and reordered |
|---|---:|---:|---:|---:|
| Detection only | 330.0 | 114 | 114 | 0 |
| Prediction: warn | 315.6 | 129 | 129 | 0 |
| **Prediction: prevent** | **361.7** | **0** | **0** | 178 |

![Prediction evaluation](results/prediction_eval.png)

Reordering a request is cheaper than aborting a victim and retrying. In a separate low-contention run
(2 clients, 6 locks), **4 of 5 runs had no deadlock at all, yet the server predicted the risk in every one
of them**. Detection alone would have reported nothing.

### Cost of the crash-recovery journal

| Workload | No journal | Journal | Journal + fsync |
|---|---:|---:|---:|
| Uncontended, 1 client | 2,182 | 2,327 | 49 |
| Uncontended, 16 clients | 21,310 | 11,155 | 54 |
| Contended, 16 clients | 6,620 | 6,348 | 51 |

| Locks held at crash | Journal size | Restart until listening | RESUME reply |
|---:|---:|---:|---:|
| 1,000 | 35.9 KB | 65.2 ms | 1.0 ms |
| 50,000 | 1.89 MB | 152.1 ms | 53.5 ms |

The journal costs almost nothing at low concurrency. It halves throughput with 16 parallel clients
because the `write()` sits inside the global critical section, and `fdatasync()` per record caps the
server at about 50 ops/s, which is what group commit would fix.

More detail: [results/BENCHMARK.md](results/BENCHMARK.md), [results/persistence_benchmark.md](results/persistence_benchmark.md), [results/prediction_eval.md](results/prediction_eval.md).

## Testing

| Suite | Result |
|---|---|
| C++ unit tests | **24 / 24 passed** (192 checks) |
| End-to-end tests (real processes, real sockets, real `SIGKILL`) | **31 / 31 passed** |
| End-to-end suite repeated 5× | all passed |
| Unit + end-to-end under **ThreadSanitizer** | all passed, **0 data races** |

The end-to-end suite runs the server with `--check-invariants`, which verifies lock-table consistency
after every change. It covers exclusive locking, ownership, FIFO order, 2- and 3-client deadlocks, a
control experiment with detection disabled, holder and waiter crashes, concurrency and simultaneous
requests, malformed input, slow consumers, shutdown and restart, server `kill -9` + `RESUME`, grace-period
expiry, client auto-reconnect, torn/corrupt journal records, deadlock prediction (warn, prevent, random
stress) and hold timeouts.

![Test run](docs/images/test_run.png)

Details: [results/TEST_RESULTS.md](results/TEST_RESULTS.md) · [docs/TESTING.md](docs/TESTING.md).

## Project layout

```
include/   headers: types, logger, net, protocol, wait_for_graph, lock_manager, journal, server, client
src/       lock_manager.cpp   lock table, FIFO queues, prediction, detection & recovery, cleanup, RESUME
           wait_for_graph.cpp wait-for graph + three-colour DFS
           journal.cpp        write-ahead journal: CRC-32 records, replay, compaction, directory lock
           server.cpp         sessions, reader/writer threads, accept loop, grace-period timer, shutdown
           net.cpp            socket helpers and stream framing
           protocol.cpp       command parsing, validation, reply building
           client.cpp         interactive client with auto-reconnect and RESUME
           logger.cpp         asynchronous logger
           bench_client.cpp   benchmark load generator
           main_server.cpp, main_client.cpp
tests/     unit_tests.cpp (C++), run_tests.py (end-to-end harness)
scripts/   demo.sh, dashboard.py, run_benchmark.py, plot_results.py,
           run_persistence_benchmark.py, run_prediction_eval.py
docs/      design documents, project report, figures
results/   benchmark CSVs, graphs, test outputs
```

## Documentation

* [docs/REPORT.md](docs/REPORT.md): the full project report
* [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): processes, threads, locking rules, data structures
* [docs/ALGORITHMS.md](docs/ALGORITHMS.md): acquire/release, wait-for graph, DFS, recovery, cleanup, complexity
* [docs/DEADLOCK_PREDICTION.md](docs/DEADLOCK_PREDICTION.md): the novelty, in detail, with results
* [docs/CRASH_RECOVERY.md](docs/CRASH_RECOVERY.md): journal, RESUME, grace period and the safety argument
* [docs/PROTOCOL.md](docs/PROTOCOL.md): the DLM/1.0 wire protocol
* [docs/TESTING.md](docs/TESTING.md): test methodology and catalogue
* [docs/DEMO_GUIDE.md](docs/DEMO_GUIDE.md): demo commands and expected output
* [docs/CODE_WALKTHROUGH.pdf](docs/CODE_WALKTHROUGH.pdf): how one request travels through the source files

## Limitations and future work

**Current boundaries:** a single, centralised server (no replication or automatic fail-over); only lock
ownership is journaled (waiting requests are re-sent by clients); exclusive, non-re-entrant locks only;
one pending request per client; client failure detected via TCP close; evaluated on one machine over
loopback.

**Next steps:**
- Heartbeat-based leases for clients on crashed machines or behind network partitions
- Journal replication with Raft for instant fail-over
- Group commit (one `fdatasync()` per batch)
- Shared (reader/writer) locks and multiple outstanding requests per client
- Persisting the learned lock-order graph, with admin approval of learned orders
- Fencing tokens
- Sharding the lock table with an `epoll` event loop to go past the single-mutex limit
- Keeping a victim's original timestamp across retries (as in wait-die) to avoid starvation

## Author

**Tharun Guru Karthic A**, B.Tech Information Technology, VIT Vellore
GitHub: [@Tharungk2005](https://github.com/Tharungk2005)

Developed for BITE303P Operating Systems Lab under the guidance of **Dr. Harshita Patel**, Associate Professor, SCORE, VIT Vellore.

## License

Released under the [MIT License](LICENSE).

# Distributed Lock Manager over TCP Sockets

**Operating Systems Project Report**

---

## 1. Title and Abstract

**Title:** Distributed Lock Manager over TCP Sockets: named exclusive locks with FIFO wait queues,
wait-for-graph deadlock detection and recovery, automatic crash cleanup, and server crash recovery.

**Abstract.** Independent processes that share a resource (a file, a database row, a printer) need
mutual exclusion. A `pthread_mutex` works only inside one process, so separate processes need a lock
service. This project implements one: a **lock server process** written in C++17 with POSIX TCP sockets
and pthreads (via `std::thread`). Any number of independent **client processes** connect to it and
`LOCK`, `TRYLOCK` and `UNLOCK` named resources. The server guarantees exclusive ownership and checks that
only the owner releases a lock. Requests for busy locks wait in FIFO queues without blocking any server
thread, and the server notifies a waiter asynchronously when the lock is granted. Clients may lock in any order, so
deadlocks between processes are possible. The server keeps a **wait-for graph** derived from its lock table,
runs **depth-first-search cycle detection** whenever a request has to wait, and **recovers** by aborting the
youngest waiting request in the cycle. When a client disconnects or crashes, its pending requests are removed
and its locks are handed to the next waiters. The server can also survive **its own crash**: with
`--state-dir` it appends every grant and release to a CRC-checked **write-ahead journal** before the client
is told. After a restart it replays the journal, reserves the recovered locks for a grace period, and lets
each client reclaim them with a session token (`RESUME`). **As its novelty, the server also predicts deadlocks before they happen**: it learns the order in which clients take locks and warns about, or in prevent mode refuses, a request that goes against a learned order. In the experiments prevent mode removed every deadlock (0 instead of a median of 114 per run) and raised throughput by about 10 %. The system was verified by 23 C++ unit tests, 30
end-to-end tests with real processes and sockets, including `kill -9` of clients and of the server (also
run under ThreadSanitizer, with no races reported), and a benchmark: about 60 µs per uncontended lock on loopback, up to about 27,000 lock/unlock
cycles per second, and about 55 µs from deadlock formation to victim notification.

## 2. Problem Statement

Build a lock server as a separate process. Multiple independent client processes connect over TCP and
request or release **named exclusive locks**. The server must: serialise access correctly despite
concurrent client threads; queue requests for unavailable locks; build a wait-for graph spanning the client
processes; **detect** deadlocks with graph cycle detection; **recover** with a documented policy; and
clean up after clients that disconnect or crash. As an extension, the lock state must survive a
crash of the server process itself, so that a restart does not silently cancel locks that clients
believe they still hold.

## 3. Motivation and Objectives

*Motivation.* OS synchronisation primitives (mutexes, semaphores) work only for threads that share
memory. Distributed and multi-process systems need the same guarantees across process boundaries.
Examples are Google Chubby, Apache ZooKeeper locks and database lock managers. Building a small version
exercises most core OS concepts at once: processes, threads, IPC, critical sections, deadlock theory and
failure handling.

*Objectives.*
1. A correct, thread-safe lock table with exclusive, non-re-entrant locks and ownership validation.
2. A robust protocol on top of a TCP byte stream.
3. Non-blocking server design: a waiting LOCK never ties up a server thread.
4. Real deadlock detection (wait-for graph + DFS) and deterministic recovery.
5. Automatic cleanup on disconnect or crash.
6. Automated tests, race detection, and measured performance.
7. Server crash recovery: a write-ahead journal and a recovery protocol, so that lock ownership survives
   `kill -9` of the server.

## 4. Requirements

### Functional

| # | Requirement | Status |
|---|---|---|
| F1 | TCP server on a configurable port (`--port`) | Implemented, tested (all e2e tests) |
| F2 | Many simultaneous clients | Implemented, tested (J: 8, J2: 10, benchmark: 16) |
| F3 | Independent client executable (`lock_client`) | Implemented, tested (H, L, L2, N) |
| F4 | Named exclusive locks: LOCK / TRYLOCK / UNLOCK / UNLOCKALL | Implemented, tested (B, C, D) |
| F5 | Ownership validation; non-re-entrant | Implemented, tested (D) |
| F6 | FIFO waiting queues; CANCEL of a waiting request | Implemented, tested (E, J2) |
| F7 | Wait-for graph across client processes | Implemented, tested (F, G, G3, STATUS output) |
| F8 | Deadlock detection by cycle detection | Implemented, tested (F, G2, M2, unit tests) |
| F9 | Deadlock recovery (abort youngest request) | Implemented, tested (G, G2, M2) |
| F10 | Cleanup of locks/requests of disconnected clients | Implemented, tested (H, I, I2) |
| F11 | Logging with timestamps; client status messages | Implemented (all demos/tests) |
| F12 | STATUS: locks, owners, queues, graph, cycle check, last deadlock | Implemented, tested (used by most tests) |
| F14 | Live terminal dashboard (`scripts/dashboard.py`, a STATUS-polling client) | Implemented, tested (O) |
| F13 | Graceful shutdown (SIGINT/SIGTERM) and restart | Implemented, tested (L) |
| F15 | Server crash recovery: write-ahead journal, torn-write detection, compaction, session tokens, epochs, `RESUME`, grace period, client auto-reconnect | Implemented, tested (P, P2, P3, P4, P5; 5 unit tests) |

### Non-functional

| Requirement | How it is met |
|---|---|
| Correct synchronisation | one mutex for the lock table; lock ordering; invariant checker; ThreadSanitizer run |
| Robust input handling | max line 256 B, validation, binary rejection; test K |
| Isolation between clients | per-session writer thread + bounded outbox + send timeout; test K2 |
| Determinism / reproducibility | ordered maps, fixed seeds, scripted demo, fresh server per test |
| Performance | ~60 µs uncontended LOCK on loopback; ~27 k cycles/s; see §19 |
| Readability | about 3,500 lines of commented C++ (plus about 540 lines of C++ unit tests) split into separate layers |

### Not implemented (do not claim)

Shared/read locks, lock leases/timeouts, heartbeats, server replication or fail-over (the server
*recovers* after a restart but is unavailable while it is down), fencing tokens, persistence of wait queues,
authentication/encryption, cross-machine operation (designed for it, but **not tested**), a test of real
power loss (`--fsync` is designed for it; the tests kill the process), native Windows build.

## 5. Operating Systems Concepts Involved

| Concept | Where it appears |
|---|---|
| Processes | server and each client are separate OS processes; a crash is simulated with `kill -9` |
| Threads | 2 threads per client session + accept thread + logger thread in the server; 2 threads in each client |
| IPC | TCP sockets (`socket`, `bind`, `listen`, `accept4`, `connect`, `send`, `recv`) |
| Critical section / mutual exclusion | `LockManager::mu_` protects the lock table; the lock service itself provides mutual exclusion between processes |
| Race conditions | prevented by atomic check-and-update under one mutex; checked with ThreadSanitizer |
| Condition variables | outbox writer, logger writer, shutdown wait, client reply wait |
| Producer–consumer | per-session outbox (many producers, one consumer thread) |
| Deadlock: Coffman conditions | all four can occur between clients; detected and broken by recovery |
| Wait-for graph / resource-allocation graph | built from the lock table; cycle = deadlock |
| Deadlock prevention | used *inside* the server: fixed global lock order for its own mutexes |
| Starvation / fairness | FIFO queues |
| Signals | SIGINT/SIGTERM handled with the async-signal-safe self-pipe trick; SIGPIPE ignored |
| I/O multiplexing | `poll()` on the listening socket and the wake-up pipe |
| File descriptors / resource cleanup | RAII: `Session` closes its socket; `SOCK_CLOEXEC` |
| Kernel buffers & blocking I/O | partial reads/writes, `SO_SNDTIMEO`, `TCP_NODELAY`, EOF vs RST |
| File systems & durability | write-ahead journal with `O_APPEND`; page cache vs `fdatasync()`; atomic `rename()` for snapshots; directory `fsync` |
| Crash consistency | torn writes detected by CRC-32 per record; replay stops at the first bad record; idempotent recovery |
| File locking | `flock(LOCK_EX\|LOCK_NB)` stops two servers from using one state directory; the kernel releases it when the process dies |
| Timers | the crash-recovery grace period is the `poll()` timeout of the accept loop |

## 6. Architecture

```mermaid
flowchart LR
    subgraph CL["Independent client processes"]
        A["lock_client A"]
        B["lock_client B"]
    end
    subgraph SV["lock_server process"]
        ACC["accept loop<br/>poll()"]
        R["reader thread<br/>(1 per client)"]
        W["writer thread + outbox<br/>(1 per client)"]
        LM[("LockManager<br/>lock table, FIFO queues<br/>mutex mu_")]
        G["WaitForGraph<br/>DFS"]
        J[("Journal<br/>dlm.journal on disk<br/>(--state-dir)")]
    end
    A <-- TCP --> R
    A <-- TCP --> W
    B <-- TCP --> ACC
    R --> LM --> G
    LM -- "grant/release written first" --> J
    LM -- "deliver() = append to outbox" --> W
```

Layers: **net** (sockets, stream framing) → **protocol** (parse/format) → **server** (sessions,
threads) → **LockManager** (lock semantics, no socket code) → **WaitForGraph** (pure algorithm).
Details: [ARCHITECTURE.md](ARCHITECTURE.md).

## 7. Client–Server Communication Flow

```mermaid
sequenceDiagram
    participant A as Client A
    participant S as Lock server
    participant B as Client B
    A->>S: LOCK X
    S-->>A: OK GRANTED X
    B->>S: LOCK X
    S-->>B: OK QUEUED X owner=1 position=1
    Note over B: B's process is free:<br/>it may send STATUS, CANCEL...
    A->>S: UNLOCK X
    S-->>A: OK RELEASED X
    S-->>B: EVENT GRANTED X waited_ms=2713
```

A queued LOCK is answered at once with `OK QUEUED`. The grant arrives later as an **asynchronous
`EVENT`**. The client's receiver thread prints events as they arrive, and its local `WAIT` command blocks
until the request is resolved.

## 8. Protocol Specification (summary)

Newline-terminated ASCII lines, max 256 bytes, printable characters only. Every command gets exactly one
`OK …`/`ERR …` reply. `EVENT …` lines are asynchronous.

| Command | Replies |
|---|---|
| `LOCK r` | `OK GRANTED r` · `OK QUEUED r owner=<id> position=<n>` then `EVENT GRANTED r waited_ms=<ms>` or `EVENT ABORTED r reason=DEADLOCK cycle=<path>` · `ERR ALREADY_OWNER` · `ERR ALREADY_WAITING` |
| `TRYLOCK r` | `OK GRANTED r` · `ERR BUSY r owner=<id>` |
| `UNLOCK r` | `OK RELEASED r` · `ERR NOT_OWNER r owner=<id>` · `ERR NOT_HELD r` |
| `UNLOCKALL` / `CANCEL [r]` | `OK RELEASED_ALL count=<n> locks=<list>` / `OK CANCELLED r` · `ERR NOT_WAITING` |
| `STATUS` / `HELP` | `OK STATUS <n>` / `OK HELP <n>` + n lines |
| `NAME l` / `PING` / `QUIT` | `OK NAME l` / `OK PONG` / `OK BYE` |

Full specification, including framing rules and the STATUS format: [PROTOCOL.md](PROTOCOL.md).

## 9. Lock-Manager Data Structures

```cpp
struct LockState  { ClientId owner; time_point acquiredAt; std::deque<Waiter> waiters; };  // FIFO
struct ClientInfo { std::string name; std::set<std::string> held;
                    std::optional<PendingRequest> pending; };    // at most one waiting LOCK
std::map<std::string, LockState> locks_;     // only HELD locks; free locks are erased
std::map<ClientId, ClientInfo>   clients_;   // connected sessions
uint64_t nextSeq_;                           // request numbers (age, for victim choice)
```

Ownership is stored in both directions (`owner` and `held`). An invariant checker
(`checkInvariantsLocked`) verifies that both directions agree, that every queue entry matches exactly one pending
request, that no waiter is the owner, and that no cycle survives.

## 10. Lock Acquisition and Release Algorithms

*Acquire:* reject if already owner (non-re-entrant) or already waiting. If the lock is free, grant it. Otherwise
append to the FIFO queue, reply `QUEUED`, and run deadlock detection.
*Release:* only the owner may release. Remove ownership. If there are waiters, pop the first, make it the owner and send it
`EVENT GRANTED`, all in the same critical section, so no other client can slip in and a cancelled or dead
request can never be granted. If there are no waiters, erase the entry.
Pseudocode: [ALGORITHMS.md §1–2](ALGORITHMS.md).

## 11. Wait-for Graph Construction

For each held lock and each waiter in its queue, add edge `waiter → owner` labelled with the resource.
The graph is **rebuilt from the lock table** whenever it is needed (detection, STATUS), so it always
reflects the real state. Each waiting client waits for exactly one lock, which has exactly one owner, so
every node has at most one outgoing edge (E ≤ V).

## 12. Deadlock Cycle Detection

Three-colour DFS (white = unvisited, gray = on the current path, black = done). An edge to a gray node is a
back edge, and the current path from that node plus this edge is the cycle. The traversal is
deterministic (ordered map). Complexity **O(V + E)**.

Detection runs **after every LOCK that has to wait**. Only that operation adds an edge, and any new cycle must
contain the new edge, so a deadlock is detected in the same critical section that creates it.

Example (real server log):

```
[INFO] Client 2(B) waiting for lock X (held by 1(A), queue position 1, request #2)
[WARN] DEADLOCK detected! cycle: 1(A) --waits for Y--> 2(B) --waits for X--> 1(A)
[WARN]   wait-for graph: 2(B) -> 1(A) [X]; 1(A) -> 2(B) [Y]
[WARN]   RECOVERY: aborted request #2 of client 2(B) for lock X (youngest request in the cycle); client 2(B) keeps its locks [Y]
[INFO]   wait-for graph after recovery: 1(A) -> 2(B) [Y]  => no cycle, deadlock resolved
```

## 13. Deadlock Recovery Policy

**Policy: abort the youngest waiting request in the cycle** (largest request number).

* The request is removed from its queue and its client receives
  `EVENT ABORTED <r> reason=DEADLOCK cycle=<path>`.
* The victim **keeps all locks it already holds**. The server never pre-empts a held lock, because the
  holder may be in the middle of its critical section. The victim is expected to release (`UNLOCKALL`) and retry,
  as a database transaction does when chosen as deadlock victim.
* The victim's pending request was its only outgoing edge, so removing it breaks the cycle. The graph
  is then rebuilt and re-checked.
* Remaining waiters are no longer deadlocked. They continue as soon as the victim releases.

*Detection vs prevention vs avoidance.* **Prevention** (removing a Coffman condition, e.g. by a global
lock order) is used only *inside the server* for its own mutexes. **Avoidance** (Banker's algorithm) needs
each client's maximum demand in advance, which a lock service does not have. **Detection + recovery** is used
for client deadlocks.

## 14. Client Failure Handling

* **Detection:** `recv()` = 0 (FIN, which the kernel also sends when a killed process's sockets are closed),
  `recv()` = −1 with `ECONNRESET` (RST), or a failed or timed-out `send()`.
* **Cleanup (`disconnectClient`, idempotent):** (1) remove the pending request from its queue, so nothing can
  be granted to the dead client; (2) release each held lock with FIFO hand-off to the next waiter; (3)
  forget the client; (4) re-run detection. Each step is logged.
* **Exactly-once:** `finishSession` is guarded by an atomic flag, and `disconnectClient` returns false if
  the client is already gone. Multiple error paths therefore cannot double-clean.
* **Limitation:** a power loss or network partition at the client side sends no FIN/RST. Such a
  half-open connection is not detected until a send to it fails. TCP disconnect detection is **not**
  perfect crash detection. Real systems use heartbeats and lease expiry (future work).
* **Server crash without `--state-dir`:** all lock state is in memory, so it is lost. Clients detect the
  lost connection (exit code 3, test L2).

### 14.1 Server crash recovery (`--state-dir`)

Full design and safety argument: [CRASH_RECOVERY.md](CRASH_RECOVERY.md).

* **Write-ahead journal.** `grantLocked`/`releaseLocked` append `G <resource> <session>` / `R <resource>`
  to `<state-dir>/dlm.journal` *before* the reply is queued, while `mu_` is held, so the journal order is the
  real order. One `write()` per record (`O_APPEND`): only the last line can be torn by a crash.
* **Torn-write detection.** Every line ends with the CRC-32 of its content. Replay stops at the first line
  that fails the check, and ignores everything after it.
* **Compaction.** At start-up and every 10,000 records the journal is replaced by a snapshot (one line per
  owned lock), written to a temporary file, `fsync`'ed and atomically `rename()`d.
* **Durability.** By default a record survives a *process* crash (it is in the page cache). `--fsync` adds
  `fdatasync()` per record, which also survives a power cut, at a large cost (§19).
* **Identity across restarts.** Client ids die with the connections, so every session has a random 64-bit
  **session token** (sent in `EVENT WELCOME`) and the journal stores owners by token. The **epoch** counts
  server incarnations.
* **Recovery protocol.** On restart the journal is replayed. Each owning token becomes a *recovered session*
  whose locks are **reserved** for `--recovery-grace-ms` (default 10 s): `TRYLOCK` → `BUSY`, `LOCK` queues.
  The client reconnects and sends `RESUME <token>` → `OK RESUMED … locks=X,Y`. When the grace period
  ends, unclaimed locks are released to their FIFO waiters, and a late `RESUME` gets `UNKNOWN_SESSION`.
  Wait queues are not persisted; waiters re-send `LOCK`.
* **Client.** `lock_client --reconnect` reconnects automatically, sends `RESUME`, and prints whether the
  locks were recovered. If they were not, it prints a warning.
* **Clean shutdown** releases (and journals) every lock, so only a crash leaves locks to recover.
* **Limits.** This is recovery, not availability: while the server is down nobody can lock. A client that
  keeps running past the grace period without checking is not stopped (fencing tokens: future work).

### 14.2 Novelty: deadlock prediction by lock-order learning

Full description and results: [DEADLOCK_PREDICTION.md](DEADLOCK_PREDICTION.md).

* **Gap.** Lock services (Chubby, ZooKeeper) leave client deadlocks to the application; databases
  detect them only after they happen; avoidance (Banker's) needs maximum claims in advance.
* **Idea.** When a client holding X requests Y, the server learns the order X → Y in a **lock-order
  graph** (nodes = locks). A BFS for an existing path Y → … → X reveals that two clients following
  these orders concurrently could deadlock, **before** it happens. Kernel lockdep does this for
  threads in one kernel; here it works for independent processes over a network lock service.
* **Modes.** `--deadlock-prediction warn` (default) sends `EVENT WARNING POTENTIAL_DEADLOCK` and logs
  it. `prevent` refuses the request with `ERR ORDER_VIOLATION`, which keeps the order graph acyclic,
  so no wait-for cycle can form (a lock hierarchy that is learned, not hand-written).
* **Result** (`scripts/run_prediction_eval.py`; 6 clients, 4 locks, random orders, 5 runs, medians):
  detection only had 114 deadlocks and 114 aborted requests at 330 rounds/s; prevent mode had **0
  deadlocks, 0 aborts at 362 rounds/s**. In a low-contention experiment, **4 of 5 runs predicted
  the risk although no deadlock ever occurred**.
* **Limits.** Possible false positives; in prevent mode the first-seen order wins.

## 15. Concurrency and Synchronisation Design

* **One coarse lock** (`LockManager::mu_`) for the whole lock table. Every command is one atomic
  operation, and the detector always sees a consistent table.
* **No thread waits for a lock-manager lock to become free.** Waiting is represented by queue entries, so a busy LOCK never
  blocks a thread.
* **No network I/O under any mutex.** Replies are appended to a per-session outbox (inside `mu_`, which keeps
  their order consistent), and a per-session writer thread sends them with no lock held.
* **Lock ordering** `mu_ → sessionsMu_ → Session::mu_`; logger = leaf. This rules out deadlock among
  the server's own mutexes.
* **Asynchronous logger.** Synchronous logging inside `mu_` was measured to raise mean latency from 54 µs to
  860 µs on a slow file system, so the log is written by a background thread.
* **Slow clients** are isolated: outbox limit 10,000 messages, `SO_SNDTIMEO` 5 s.
* **Shutdown:** the signal handler only writes to a self-pipe (async-signal-safe). `poll()` wakes up, the server
  sends `EVENT SHUTDOWN`, `shutdown(SHUT_RD)` ends every reader, and the main thread waits for all
  client threads on a condition variable.

## 16. Implementation Details

| File | Lines | Role |
|---|---:|---|
| `src/lock_manager.cpp` | 663 | lock table, queues, detection, recovery, cleanup, invariants, STATUS, crash-recovery restore / RESUME / grace-period expiry |
| `src/wait_for_graph.cpp` | 69 | wait-for graph, 3-colour DFS |
| `src/server.cpp` | 382 | sessions, reader/writer threads, accept loop (also the grace-period timer), dispatch, journal start-up, shutdown |
| `src/net.cpp` | 177 | `sendAll`, `LineReader`, connect/listen helpers |
| `src/protocol.cpp` | 179 | command parser/validator, reply builders, HELP |
| `src/client.cpp` | 449 | interactive client, receiver thread, friendly messages, auto-reconnect + RESUME |
| `src/logger.cpp` | 128 | asynchronous timestamped logger |
| `src/main_server.cpp`, `src/main_client.cpp` | 133, 79 | argument parsing, signals |
| `src/bench_client.cpp` | 292 | load generator |
| `src/journal.cpp` | 263 | write-ahead journal: CRC-32 records, replay, snapshot compaction, `flock` |
| `tests/unit_tests.cpp` | 541 | C++ unit tests |
| `tests/run_tests.py` | 1107 | end-to-end test harness |

Language C++17 (standard library + POSIX only, no external libraries). Build with GNU Make and g++, with
`-Wall -Wextra -Wpedantic` and zero warnings.

## 17. Build and Execution Instructions

```bash
# On Windows: open the "Ubuntu" app (WSL) or run `wsl` in PowerShell, then:
cd distributed-lock-manager
sudo apt install build-essential python3-matplotlib   # once (already installed on this machine)
make                                   # builds bin/lock_server, lock_client, lock_bench, unit_tests

./bin/lock_server --port 5050                          # terminal 1
./bin/lock_client --host 127.0.0.1 --port 5050 --name A   # terminal 2
./bin/lock_client --host 127.0.0.1 --port 5050 --name B   # terminal 3

make test                              # unit + end-to-end tests
make tsan                              # same tests under ThreadSanitizer
bash scripts/demo.sh all               # scripted demonstration (5 scenarios)
bash scripts/demo.sh recovery          # server crash + recovery only
./bin/lock_server --port 5050 --state-dir state            # server with crash recovery
./bin/lock_client --port 5050 --name A --reconnect         # client that RESUMEs after a crash
python3 scripts/run_benchmark.py && python3 scripts/plot_results.py
```

Server options: `--port N`, `--bind ADDR`, `--no-deadlock-detection`, `--check-invariants`,
`--max-clients N`, `--log-level debug|info|warn|error`, `--log-file PATH`, `--state-dir DIR`, `--fsync`,
`--recovery-grace-ms N`. Client options: `--host`, `--port`, `--name`, `--timeout`, `--reconnect`,
`--reconnect-timeout`.

## 18. Test Methodology and Results

Methodology: [TESTING.md](TESTING.md). Each end-to-end test starts a fresh server on an OS-chosen port with
`--check-invariants`. The harness synchronises on protocol replies rather than sleeps, and every test has a
timeout. Crashes are real (`kill -9`, TCP RST).

| Suite | Result |
|---|---|
| C++ unit tests | **23 / 23 passed** (182 checks) |
| End-to-end tests | **30 / 30 passed** |
| Unit + end-to-end under ThreadSanitizer | **23 / 23 and 30 / 30 passed, 0 race reports** |

The five crash-recovery tests (P–P5) kill a real server with `SIGKILL`, restart it on the same state
directory, and check: the recovered lock table; that recovered locks are reserved; `RESUME`; hand-off to
waiters after resume and after the grace period; the real `lock_client --reconnect`; that a corrupt and a
torn journal record are discarded; that a second server on the same directory is refused; that a clean
shutdown leaves nothing to recover; and every `RESUME` error.

Per-test details and limitations: [`results/TEST_RESULTS.md`](../results/TEST_RESULTS.md).

## 19. Performance Measurements

Loopback, 8-CPU laptop under WSL2, fresh server per configuration, 3 runs, medians shown.
Full analysis: [`results/BENCHMARK.md`](../results/BENCHMARK.md).

| Clients | Uncontended LOCK p50 / p95 (µs) | Uncontended cycles/s | Contended LOCK p50 (µs) | Contended cycles/s |
|---:|---:|---:|---:|---:|
| 1 | 59.7 / 80.1 | 8,300 | 57.8 | 8,171 |
| 4 | 91.4 / 174.7 | 19,932 | 240.1 | 12,319 |
| 8 | 111.4 / 343.0 | 27,166 | 583.9 | 11,800 |
| 16 | 147.0 / 847.3 | 27,665 | 1295.0 | 11,197 |

Deadlock resolution: median **55 µs** (p95 68 µs). PING round-trip baseline: 49 µs (1 client).

![Latency vs clients](../results/latency_vs_clients.png)
![Throughput vs clients](../results/throughput_vs_clients.png)

**Findings.** (1) A remote lock costs about one network round trip; the lock-table work is about 10 µs of the
60 µs. (2) Throughput flattens at about 27 k cycles/s: one global mutex, and 8 CPUs shared by the server and
load generator. (3) A single hot lock is a serial bottleneck at about 12 k hand-offs/s, and waiting time
grows linearly with the number of competitors (~86 µs per hand-off). (4) Deadlock handling adds almost
nothing at this scale. **Overhead of centralised coordination:** every operation, even uncontended, costs
a round trip to one server, which is roughly 1000× a local mutex. The server is also a single point of failure.

### 19.1 Cost of server crash recovery

`python3 scripts/run_persistence_benchmark.py`: three server configurations interleaved in one
session, fresh server per measurement, medians of 3 runs. Lock acquisitions per second:

| Workload, clients | No journal | Journal | Journal + `--fsync` |
|---|---:|---:|---:|
| uncontended, 1 | 2,182 | 2,327 | 49 |
| uncontended, 4 | 11,797 | 9,141 | 53 |
| uncontended, 16 | 21,310 | 11,155 | 54 |
| contended, 1 | 2,180 | 2,038 | 51 |
| contended, 4 | 4,222 | 4,262 | 52 |
| contended, 16 | 6,620 | 6,348 | 51 |

Restart after `kill -9` of a server holding N locks:

| Locks held at the crash | Journal size | Restart until listening (incl. replay + snapshot) | RESUME of all locks | Recovered |
|---:|---:|---:|---:|---:|
| 100 | 3.5 KB | 47 ms | 0.3 ms | 100 |
| 1,000 | 36 KB | 65 ms | 1.0 ms | 1,000 |
| 10,000 | 369 KB | 85 ms | 7.7 ms | 10,000 |
| 50,000 | 1.9 MB | 152 ms | 53.5 ms | 50,000 |

![Cost of the journal](../results/persistence_overhead.png)

**Findings.** (1) With few clients, or on one contended lock, the journal costs nothing measurable. (2) With
16 parallel clients it halves throughput, because the `write()` is inside the global critical section.
(3) `--fsync` caps the server at about 50 operations/s (one ~10 ms `fdatasync()` per grant and release,
under the mutex), which is the price of power-failure durability. (4) Restart and `RESUME` take
milliseconds even with 50,000 locks. These numbers come from a later session in which the machine was slower
(PING ≈ 140 µs instead of 49 µs), so compare them only with each other. Details:
[CRASH_RECOVERY.md §6](CRASH_RECOVERY.md#6-cost-measured).

## 20. Complexity Analysis

| Operation | Time |
|---|---|
| LOCK/TRYLOCK/UNLOCK (no waiters) | O(log n), n = held locks |
| LOCK that queues (incl. detection) | O(log n + V), V = clients |
| UNLOCK with FIFO hand-off | O(log n + log V) |
| CANCEL / remove a waiter | O(q), q = queue length |
| Cycle detection (DFS) | O(V + E) with E ≤ V |
| Disconnect cleanup (h held locks) | O(h log n + q + V) |
| Journal append | O(1) + one `write()` (+ `fdatasync()` with `--fsync`) |
| Restart: replay + snapshot | O(R log n), R ≤ 10,000 + n records |
| RESUME (h locks) | O(C + h log n), C = sessions |
| Memory | O(locks + clients + waiters) |

## 21. Limitations and Future Improvements

| Limitation | Possible improvement |
|---|---|
| Single central server: lock state now **survives** a crash (journal + RESUME), but the service is unavailable until it restarts | replicate the journal with a consensus protocol (Raft/Paxos) for automatic fail-over |
| `--fsync` durability is slow (~50 ops/s on this disk) | group commit: one `fdatasync()` for a batch of records |
| A client that does not reconnect may keep using a lock released after the grace period | fencing tokens: a lock version number checked by the protected resource |
| Half-open connections not detected | heartbeats / TCP keepalive + **lock leases** that expire |
| Victim keeps its locks; a victim that never releases blocks others | lease expiry; optional "abort and release all" policy |
| Youngest-victim may abort the same client repeatedly (possible livelock under heavy contention) | keep the original timestamp across retries (as in wait-die / wound-wait) |
| Exclusive locks only; one pending request per client | shared/exclusive (reader/writer) locks; multiple outstanding requests |
| One global mutex limits throughput (~27 k cycles/s) | shard the lock table by resource hash; run detection on a snapshot |
| 2 threads per client | `epoll` event loop with a thread pool |
| No authentication or encryption | TLS, client authentication |
| Only tested on one machine (loopback) | multi-host testing |

## 22. Conclusion

The project delivers a working lock service as a separate server process, with independent client
processes communicating over TCP. It provides exclusive named locks with ownership validation, FIFO
waiting without blocked server threads, real wait-for-graph deadlock detection with a deterministic
recovery policy that is shown to break every cycle, and automatic cleanup when clients disconnect or are
killed. The server also recovers from **its own crash**: a CRC-checked write-ahead journal, compaction by
atomic rename, session tokens, epochs and the `RESUME` protocol with a grace period make lock ownership
survive `kill -9` of the server. Correctness was checked by unit tests (including 20,000 random operations
with invariant checks), 27 end-to-end tests with real processes and sockets, and ThreadSanitizer. Performance was measured
rather than estimated. The measurements also show the cost of centralised coordination: every lock operation costs a
network round trip, and one server and one mutex become the bottleneck and the single point of
failure. The journal removes the *loss of state* on a crash, but not the downtime. Replication, leases and
sharding are the natural next steps.

## 23. References

1. A. Silberschatz, P. B. Galvin, G. Gagne, *Operating System Concepts*, 10th ed., Wiley, 2018. Ch. 6–8 (synchronisation, deadlocks: Coffman conditions, wait-for graphs, detection and recovery).
2. A. S. Tanenbaum, H. Bos, *Modern Operating Systems*, 4th ed., Pearson, 2014. Ch. 6 (Deadlocks).
3. E. G. Coffman, M. Elphick, A. Shoshani, "System Deadlocks," *ACM Computing Surveys* 3(2), 1971.
4. W. R. Stevens, B. Fenner, A. M. Rudoff, *UNIX Network Programming, Vol. 1*, 3rd ed., Addison-Wesley, 2003 (TCP sockets, partial reads/writes, `SO_LINGER`, signals).
5. M. Kerrisk, *The Linux Programming Interface*, No Starch Press, 2010. Linux man pages: `socket(7)`, `tcp(7)`, `send(2)`, `recv(2)`, `poll(2)`, `shutdown(2)`, `signal-safety(7)`, `pthreads(7)`.
6. M. Burrows, "The Chubby lock service for loosely-coupled distributed systems," *OSDI*, 2006.
7. P. Hunt, M. Konar, F. Junqueira, B. Reed, "ZooKeeper: Wait-free coordination for Internet-scale systems," *USENIX ATC*, 2010.
8. T. H. Cormen et al., *Introduction to Algorithms*, 3rd ed., MIT Press. §22.3 (depth-first search, white/gray/black colouring).
9. ThreadSanitizer documentation, https://clang.llvm.org/docs/ThreadSanitizer.html and https://github.com/google/sanitizers/wiki/ThreadSanitizerCppManual
10. cppreference.com: `std::mutex`, `std::condition_variable`, `std::thread`.
11. C. Mohan, D. Haderle, B. Lindsay, H. Pirahesh, P. Schwarz, "ARIES: A Transaction Recovery Method Supporting Fine-Granularity Locking and Partial Rollbacks Using Write-Ahead Logging," *ACM TODS* 17(1), 1992 (write-ahead logging).
12. T. S. Pillai et al., "All File Systems Are Not Created Equal: On the Complexity of Crafting Crash-Consistent Applications," *OSDI*, 2014 (`fsync`, atomic `rename`, torn writes).
13. M. Kleppmann, "How to do distributed locking," 2016, https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html (fencing tokens).
14. Linux man pages: `fsync(2)`/`fdatasync(2)`, `rename(2)`, `flock(2)`, `open(2)` (`O_APPEND`).

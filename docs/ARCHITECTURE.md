# Architecture

## 1. Big picture

```mermaid
flowchart LR
    subgraph CL["Independent client processes"]
        A["lock_client A"]
        B["lock_client B"]
        C["lock_client C / lock_bench / test client"]
    end
    subgraph SV["lock_server process"]
        ACC["Accept loop (main thread)<br/>poll(): listen socket + self-pipe"]
        subgraph S1["Session 1"]
            R1["reader thread"]
            W1["writer thread<br/>+ outbox queue"]
        end
        subgraph S2["Session 2 ..."]
            R2["reader thread"]
            W2["writer thread<br/>+ outbox queue"]
        end
        LM[("LockManager<br/>lock table + FIFO queues<br/>ONE mutex mu_")]
        G["WaitForGraph<br/>DFS cycle detection"]
        LOG["async logger thread"]
    end
    A <-- "TCP" --> R1
    A <-- "TCP" --> W1
    B <-- "TCP" --> R2
    B <-- "TCP" --> W2
    C <-- "TCP" --> ACC
    R1 -- "lock()/unlock()/..." --> LM
    R2 -- "lock()/unlock()/..." --> LM
    LM -- "build + findCycle()" --> G
    LM -- "deliver(id, msg)<br/>(append to outbox)" --> W1
    LM -- "deliver(id, msg)" --> W2
    LM -. "LOG_*()" .-> LOG
```

The same picture in ASCII:

```
   lock_client A        lock_client B        lock_client C
        |  TCP               |  TCP               |  TCP
========|====================|====================|==================  lock_server process
        v                    v                    v
  [reader 1][writer 1] [reader 2][writer 2] [reader 3][writer 3]   <- 2 threads per client
        |        ^            |        ^           |        ^
        | calls  | outbox     |        |           |        |
        v        |            v        |           v        |
  +------------------------------------------------------------+
  |  LockManager  (one std::mutex protects everything inside)   |
  |   locks_  : name -> { owner, FIFO queue of waiters }        |
  |   clients_: id   -> { held set, pending request }           |
  |   detectAndRecoverLocked() -> WaitForGraph::findCycle()     |
  +------------------------------------------------------------+
  [main thread: accept loop]                [async logger thread]
```

## 2. Modules (separation of concerns)

| Layer | Files | Responsibility | Knows about sockets? |
|---|---|---|---|
| Networking | `include/net.hpp`, `src/net.cpp` | `connect`/`listen`, `sendAll` (partial writes), `LineReader` (stream → lines), socket options | yes |
| Protocol | `include/protocol.hpp`, `src/protocol.cpp` | parsing and validating commands, building every reply string | no |
| Lock management | `include/lock_manager.hpp`, `src/lock_manager.cpp` | lock table, ownership rules, FIFO queues, deadlock detection and recovery, disconnect cleanup, invariants | **no** (talks through `MessageSink`) |
| Graph algorithm | `include/wait_for_graph.hpp`, `src/wait_for_graph.cpp` | wait-for graph and DFS cycle detection | no |
| Server | `include/server.hpp`, `src/server.cpp`, `src/main_server.cpp` | sessions, threads, accept loop, dispatch, shutdown, signals | yes |
| Client | `include/client.hpp`, `src/client.cpp`, `src/main_client.cpp` | interactive CLI, receiver thread, async event display | yes |
| Logging | `include/logger.hpp`, `src/logger.cpp` | timestamped, thread-safe, asynchronous log | no |
| Persistence | `include/journal.hpp`, `src/journal.cpp` | write-ahead journal of lock ownership (CRC-checked lines, snapshot + atomic rename, `flock` on the state directory) for **server crash recovery** | no |
| Tools | `src/bench_client.cpp` | load generator / latency measurement | yes |

`LockManager` does not depend on the network. That is why `tests/unit_tests.cpp` can test it directly with a
`RecordingSink` in place of real sockets.

## 3. Processes and threads

| Thread | Count | Does | Blocks on |
|---|---|---|---|
| main (server) | 1 | `poll()` on the listening socket and the self-pipe; `accept4()` new clients; ends the crash-recovery grace period (the `poll()` timeout is the timer) | `poll()` |
| session reader | 1 per client | `recv()` → `LineReader` → `parseCommand` → `LockManager` call | `recv()` |
| session writer | 1 per client | drains that session's outbox → `send()` | condition variable, `send()` |
| logger writer | 1 | writes queued log lines to stdout / log file | condition variable, I/O |
| client main | 1 per client process | reads stdin, sends commands, waits for the reply | `getline()`, condition variable |
| client receiver | 1 per client process | reads all server lines; prints replies and events in arrival order; with `--reconnect`, reconnects and sends `RESUME` after a server crash | `recv()` |

**Why a separate writer thread per session?** Any thread may need to notify any client. For example, A's
`UNLOCK X` must notify B with `EVENT GRANTED X`. If A's reader thread called `send()` on B's
socket and B had stopped reading, A's thread would block, and so would everything else in the
server. With a writer per session, `deliver()` only appends a string to B's in-memory outbox
(O(1), never blocks). Only B's own writer thread can block on B's socket. This is a
**producer-consumer** queue protected by a mutex and a condition variable.

A client whose outbox reaches 10,000 messages is disconnected, because it is not reading. A send that blocks for more than 5 s
(`SO_SNDTIMEO`) also disconnects it. Test **K2** checks that a flooding, non-reading client does not
slow down other clients.

## 4. Synchronisation design

### 4.1 Shared state and its locks

| Mutex | Protects | Held for |
|---|---|---|
| `LockManager::mu_` | the whole lock table: `locks_`, `clients_`, request counter, statistics | one complete operation (e.g. "release X **and** hand it to the next waiter", or "build graph, find cycle, abort victim") |
| `Server::sessionsMu_` | map id → `Session` | a lookup / insert / erase |
| `Session::mu_` | that session's outbox and flags | push / swap the queue |
| `Server::threadsMu_` | count of live client threads (for shutdown) | increment / decrement |
| `Logger g_mutex` | log queue | push / swap the queue |

**One coarse-grained lock** for the lock table is a deliberate choice. Every operation is
atomic with respect to all others, so the deadlock detector never sees a half-updated table, and
the code is easy to reason about. The cost is that all lock operations are serialised. The benchmark measured
a throughput ceiling of about 27,000 LOCK+UNLOCK cycles/s (see [REPORT.md](REPORT.md) §19).

### 4.2 Lock ordering (prevents deadlock inside the server itself)

Locks are always acquired in this order, never the reverse:

```
LockManager::mu_  ->  Server::sessionsMu_  ->  Session::mu_
Logger mutex = leaf (never acquires anything while held)
```

* `LockManager` calls `sink_.deliver()` while holding `mu_`. `Server::deliver` takes `sessionsMu_`, then
  `Session::post` takes `Session::mu_`. This follows the order.
* No code path holds `sessionsMu_` or `Session::mu_` and then calls into `LockManager`.
* The writer thread drops `Session::mu_` before calling `send()`, so **no mutex is ever held during
  network I/O**.

All threads acquire locks in the same global order, so a circular wait among the server's own
mutexes is impossible. This is the same deadlock **prevention** technique that the project's clients do
*not* use (they are free to lock in any order, so the server must **detect** their deadlocks).

### 4.3 Why replies are queued while holding `mu_`

Suppose A's thread finished `lock()` (result QUEUED) and released `mu_`, and then sent `OK QUEUED`.
Before that send, B's thread could unlock X and queue `EVENT GRANTED X` for A. A would then see the
grant **before** the queued reply. To prevent this, `LockManager` queues every reply and event through
`MessageSink::deliver` **inside** the critical section. The per-session outbox is FIFO, so each
client sees messages in exactly the order of the state changes.

### 4.4 Asynchronous logging

`LockManager` logs inside its critical section, which keeps log order identical to state-change order.
Logging is therefore asynchronous: `log()` appends to an in-memory queue and a background thread
does the I/O. **Measured during development:** with synchronous logging to a slow file system
(the Windows drive mounted in WSL), mean uncontended LOCK latency was **860 µs** (p99 22 ms).
With the async logger it was **70 µs**. This is a concrete example of why critical sections must not
contain slow I/O.

## 5. Session lifecycle

```mermaid
sequenceDiagram
    participant C as client process
    participant M as main thread (accept)
    participant R as reader thread
    participant L as LockManager
    participant W as writer thread
    C->>M: TCP connect
    M->>L: registerClient(id)
    M->>W: start writer; post "EVENT WELCOME client=id"
    M->>R: start reader thread
    loop each line
        C->>R: "LOCK X\n" (any fragmentation)
        R->>L: lock(id, "X")  [mu_ held]
        L->>W: deliver(id, "OK GRANTED X")  (outbox append)
        W->>C: send()
    end
    C-->>R: EOF / RST / QUIT
    R->>L: disconnectClient(id)  -> release locks, drop pending request, hand off
    R->>W: close outbox, join (flushes "OK BYE")
    R->>R: close socket, decrement live-thread count
```

`finishSession()` runs **once per session** (an atomic `finished_` flag), however the session
ended. `LockManager::disconnectClient()` is also idempotent, so duplicate cleanup is impossible.

## 6. Shutdown

1. SIGINT/SIGTERM → the signal handler calls `Server::requestStop()`. It only sets an atomic flag and
   `write()`s one byte to a pipe, both **async-signal-safe** (the "self-pipe trick").
2. `poll()` in the accept loop wakes up and the loop exits. The listening socket is closed.
3. Each session gets `EVENT SHUTDOWN` and `shutdown(fd, SHUT_RD)`. Its reader's `recv()` returns 0,
   so it runs the normal cleanup path.
4. The main thread waits (condition variable, 5 s timeout) until every client thread has finished. It
   forces `SHUT_RDWR` if any thread hangs.
5. The logger is flushed and the process exits with code 0.

`SIGPIPE` is ignored and every `send()` uses `MSG_NOSIGNAL`. Writing to a crashed peer therefore returns
`EPIPE` instead of killing the server.

With `--state-dir`, a clean shutdown releases (and journals) every lock, so the next start has nothing
to recover. Only a **crash** leaves owned locks in the journal. See [CRASH_RECOVERY.md](CRASH_RECOVERY.md).

## 6.1 Server crash recovery (summary)

| Step | Who | What |
|---|---|---|
| every grant / release | `LockManager` (under `mu_`) | append `G <res> <token>` / `R <res>` to the journal **before** the reply is queued (write-ahead) |
| start-up | `Journal::open` | `flock` the state dir, replay the CRC-checked records (stop at the first torn line), epoch + 1, write a compact snapshot (`tmp` + `fsync` + `rename`) |
| start-up | `LockManager::restore` | one *recovered session* per token: its locks are back in the table, reserved |
| reconnect | client → `RESUME <token>` | the locks move to the new connection |
| grace period over | `Server::run` → `expireRecovered` | unclaimed locks are released to their FIFO waiters |

The journal is called with `mu_` held and has no mutex of its own, so the lock order is unchanged.

## 7. Data structures

```cpp
struct LockState {                     // one per HELD lock (free locks are erased)
    ClientId owner;
    steady_clock::time_point acquiredAt;
    std::deque<Waiter> waiters;        // FIFO: {client, request seq}
};
struct ClientInfo {                    // one per session
    std::string name;
    std::string token;                 // session token: identity across a server crash
    bool recovered;                    // restored from the journal, not connected yet
    std::set<std::string> held;        // locks owned
    std::optional<PendingRequest> pending;  // {resource, seq, since}; at most one
};
std::map<std::string, LockState> locks_;
std::map<ClientId, ClientInfo>   clients_;
```

Ownership is recorded in both directions (`lock.owner` and `client.held`), so that both "who owns X?" and
"what does client 3 hold?" are O(log n). `checkInvariantsLocked()` verifies that both directions
agree, that every queue entry matches exactly one pending request, and so on. The tests run the server
with `--check-invariants`, which runs this check after every state change.

`std::map` (ordered) is used instead of `unordered_map`. The DFS and STATUS output therefore
visit nodes in a deterministic order, which makes tests and demos reproducible.

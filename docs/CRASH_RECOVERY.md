# Server Crash Recovery

Without this feature the lock table lives only in the server's memory. If the `lock_server`
process dies (`kill -9`, a segmentation fault, the OOM killer), every client silently loses every
lock, and a restarted server starts empty. A client that still believes it owns `X` can then
run its critical section while another client is also granted `X`.

With `--state-dir DIR` the server keeps a **write-ahead journal** of lock ownership on disk.
After a crash it can be restarted on the same directory, and clients get their locks back with a
small **recovery protocol** (`RESUME`). Without `--state-dir` the server behaves exactly as before.

```bash
./bin/lock_server --port 5050 --state-dir state                 # journal in ./state/dlm.journal
./bin/lock_client --port 5050 --name A --reconnect              # reconnects + RESUMEs by itself
bash scripts/demo.sh recovery                                   # scripted demonstration
```

## 1. The two parts

| Part | Problem it solves | Where |
|---|---|---|
| **Write-ahead journal** | the lock table must survive the death of the process | `include/journal.hpp`, `src/journal.cpp` |
| **Recovery protocol**: session tokens, epochs, `RESUME`, grace period | TCP connections and client ids do not survive a restart, so the server needs another way to know *who* owns a recovered lock | `LockManager::restore / resume / expireRecovered`, `Server::run`, `LockClient::reconnect` |

## 2. Write-ahead journal

The journal is the file `<state-dir>/dlm.journal`. It has one record per line, and each line ends
with ` *` and the **CRC-32** of the line's content:

```
E 1 *4d4ab2a1                         header: epoch (incarnation number) of the server
N c6bcfce1422cd98d A *2868cc23        session c6bc... is called "A"
G X c6bcfce1422cd98d *1b572d92        lock X granted to session c6bc...
G Y c6bcfce1422cd98d *f4059b73
G Z 5b855be4062098b2 *e84eeebc
R X *604ddea8                         lock X released
```

**Write-ahead rule.** `LockManager::grantLocked` and `releaseLocked` append the record *before*
the reply (`OK GRANTED`, `EVENT GRANTED`, `OK RELEASED`) is queued for the client. So if a client
has been told "you own X", the journal already says so. The appends happen while the LockManager
mutex is held, so the journal order is exactly the real order of state changes.

**Torn writes.** Each record is written with a single `write()` to a file opened with `O_APPEND`.
A crash can therefore damage only the last line: half-written, or never written at all. During
replay, a line whose checksum does not match is rejected, together with every line after it.
Records depend on their order, so a gap cannot be skipped. Test P4 appends a corrupt line and a
half line to a real journal, and checks that both are discarded and the valid state survives.

**Durability levels.**

| Mode | What survives | Cost |
|---|---|---|
| `--state-dir` (default) | crash of the **process** (`kill -9`, segfault). The record is in the kernel's page cache, which the kernel writes to disk even if the process is dead | one `write()` system call per change |
| `--state-dir --fsync` | also a crash of the **machine** (power loss). `fdatasync()` waits until the record is on the disk | one disk flush per change: much slower, see §6 |

**Compaction.** A journal that only grows would make every restart slower. When the server starts,
and again every 10,000 records, the journal is rewritten as a **snapshot**: the header plus one `G`
line per lock that is currently owned. The snapshot is written to `dlm.journal.tmp`, `fsync`'ed,
and then `rename()`d over the old file. `rename` is atomic on POSIX, so after a crash during
compaction the directory contains either the complete old journal or the complete new one, never
a mixture.

**One server per directory.** The server takes an exclusive `flock()` on `<state-dir>/dlm.lock`.
A second server started on the same directory by mistake is refused. If two servers wrote one
journal, it would be corrupted. The kernel drops the `flock` automatically when the process
dies, so a crash never leaves a stale lock behind (test P4).

**What is not persisted: wait queues.** A queued request has been granted nothing, so losing it
cannot cause two owners. After a crash, a waiting client is told that its request was lost and it
sends `LOCK` again. This keeps the journal small and the recovery simple.

## 3. Recovery protocol

### 3.1 Session tokens and epochs

Ownership in the lock table belongs to a *client id*. Client ids are tied to a TCP connection, and
the connection dies with the server. So every session also gets a random 64-bit **session token**
(16 hex digits), and the journal records owners by token:

```
EVENT WELCOME client=1 protocol=DLM/1.0 session=c6bcfce1422cd98d epoch=1
```

The **epoch** counts server incarnations. It is stored in the journal header and increases by one
at every start (`epoch=0` means persistence is off). A client that sees the epoch change knows
that the server restarted.

### 3.2 Restart: replay and reservation

1. `Journal::open` locks the directory and replays the journal. The result is
   `owners: resource → token` and `names: token → name`.
2. `LockManager::restore` creates one **recovered session** for each token that owns something.
   A recovered session is a normal `ClientInfo` with `recovered = true` and no connection. The
   locks are put back in the lock table, owned by these sessions.
3. A **grace period** starts (`--recovery-grace-ms`, default 10 s).

During the grace period a recovered lock is **reserved**. `TRYLOCK` on it returns `BUSY`, and `LOCK`
queues behind it as usual. Nobody else can take it, so the old owner's critical section stays safe.

### 3.3 RESUME

```
C: RESUME c6bcfce1422cd98d
S: OK RESUMED session=c6bcfce1422cd98d count=2 locks=X,Y
```

`LockManager::resume` moves every lock of the recovered session to the new connection, gives the
connection the old token (so the journal stays valid without new records), and deletes the
recovered session. Waiters already queued behind those locks stay queued; they now wait for the
new client id.

| Error | When |
|---|---|
| `ERR UNKNOWN_SESSION <token>` | no recovered session has this token: it was never valid, it was already resumed, it held nothing at the crash, or the grace period is over |
| `ERR RESUME_NOT_ALLOWED` | the connection already holds or waits for a lock. `RESUME` must come first, so two sets of locks are never merged |
| `ERR PERSISTENCE_OFF` | the server runs without `--state-dir` |

### 3.4 End of the grace period

The accept loop in `Server::run` uses the remaining grace time as its `poll()` timeout. When the
time is up, `LockManager::expireRecovered` cleans up every recovered session that did not
resume, exactly like a client disconnect: each lock goes to the first FIFO waiter, which receives
`EVENT GRANTED`. A late `RESUME` gets `UNKNOWN_SESSION`, because by then the lock may already
belong to someone else.

### 3.5 Clean shutdown

On SIGINT/SIGTERM the clients receive `EVENT SHUTDOWN` and their sessions end, so every lock is
released, and journaled as released. Locks still reserved for recovered sessions are released as
well. A restart after a clean shutdown therefore recovers nothing; only a *crash* leaves locks in
the journal.

### 3.6 Client side: `lock_client --reconnect`

When the connection breaks, the client's receiver thread keeps trying to reconnect every 250 ms
for `--reconnect-timeout` ms (default 30 s). Once connected, it sends `RESUME <old token>` before
anything else, then `NAME`, and prints the result:

```
[A] *** connection to the lock server was lost. Reconnecting for up to 30 s (you held: X,Y) ...
[A] *** reconnected as client id 4 (server epoch 2)
[A] <- OK RESUMED session=c6bcfce1422cd98d count=2 locks=X,Y
[A] *** crash recovery worked: you still own X,Y
[C] *** your queued request for 'X' was lost in the crash; send LOCK X again
```

If the locks cannot be recovered (the server has no journal, or it came back after the grace
period), the client prints a **warning** instead of silently continuing:
`*** WARNING: your locks [Q] could NOT be recovered; assume another client may own them now`
(test P3).

## 4. Safety argument

*At most one connected client believes it owns a lock, including across a server crash.*

1. Before a client is told it owns `X`, the journal contains `G X <its token>` (write-ahead
   rule). With `--fsync` this holds even after a power loss; without it, after a process crash.
2. After the restart, `X` is reserved for that token. The server grants it to nobody else until
   the token's owner resumes, or the grace period ends.
3. Only the holder of the token can resume it. Tokens are 64 random bits, given only to their own
   session, and each one can be resumed once.
4. If the owner does not come back within the grace period, the lock is released. A client that
   reconnects later is told `UNKNOWN_SESSION` and `lock_client` prints a warning, so it does not
   silently keep using `X`.

**What it does not protect against.** (a) A client that does not reconnect, keeps running its
critical section past the grace period, and never checks. Real systems close this gap with
**fencing tokens** (a lock-version number checked by the protected resource) or leases; this is
listed as future work. (b) Disk loss. The journal is on one disk of one machine. (c) Downtime: while
the server is down, nobody can lock anything. This is recovery, not replication or fail-over.

## 5. How it is tested

| Test | What it proves |
|---|---|
| unit `journal: CRC-32 line encoding…` | CRC-32 check value `CBF43926`; torn, unchecked and modified lines are rejected |
| unit `journal: replay after a crash…` | replay of G/R/N records; torn last line ignored; second open of the same directory refused; snapshot is compact |
| unit `journal: periodic compaction…` | after 191 records (with `fdatasync`) the file holds at most 11 lines: the history was compacted ≥ 19 times |
| unit `recovery: restore, reserved locks, RESUME, grace-period expiry` | full LockManager cycle across a simulated crash, with invariants checked after every operation |
| e2e **P** | `SIGKILL` of a real server; restart; locks reserved (TRYLOCK → BUSY, LOCK → queued); RESUME gives X,Y back; hand-off to the waiter; token cannot be reused; ownership checks still apply |
| e2e **P2** | a session that never resumes: its lock is released to the waiter after the grace period, not before; a late RESUME is refused |
| e2e **P3** | the real `lock_client --reconnect` survives a server crash, keeps X, keeps working; after a restart *without* a journal it warns that Q was lost |
| e2e **P4** | corrupt and torn journal tail discarded; second server on the same directory refused; clean shutdown leaves an empty table and the epoch keeps counting |
| e2e **P5** | RESUME validation: no journal, unknown token, malformed token, RESUME after LOCK |

All of them also pass under ThreadSanitizer (`make tsan`).

## 6. Cost (measured)

`python3 scripts/run_persistence_benchmark.py` runs the benchmark with three configurations
(no journal / journal / journal + fsync) and times a real restart after `SIGKILL` with up to 50,000
locks held. Each value is the median of 3 runs, with a fresh server every time. Full results:
[`results/persistence_benchmark.md`](../results/persistence_benchmark.md), graph
`results/persistence_overhead.png`.

**Lock acquisitions per second** (LOCK+UNLOCK cycles, loopback, journal on ext4 inside WSL2):

| Workload, clients | No journal | Journal | Journal + `--fsync` |
|---|---:|---:|---:|
| uncontended, 1 | 2,182 | 2,327 | 49 |
| uncontended, 4 | 11,797 | 9,141 | 53 |
| uncontended, 16 | 21,310 | 11,155 | 54 |
| contended, 1 | 2,180 | 2,038 | 51 |
| contended, 4 | 4,222 | 4,262 | 52 |
| contended, 16 | 6,620 | 6,348 | 51 |

**Restart after `kill -9` of the server:**

| Locks held at the crash | Journal size | Restart until listening (incl. replay + snapshot) | RESUME of all locks | Recovered |
|---:|---:|---:|---:|---:|
| 100 | 3.5 KB | 47 ms | 0.3 ms | 100 |
| 1,000 | 36 KB | 65 ms | 1.0 ms | 1,000 |
| 10,000 | 369 KB | 85 ms | 7.7 ms | 10,000 |
| 50,000 | 1.9 MB | 152 ms | 53.5 ms | 50,000 |

**What the numbers say.**

* **With few clients the journal is practically free.** At 1 client, and with any number of clients
  on one contended lock, the difference is within run-to-run noise: one `write()` of about 35 bytes
  into the page cache is small next to a network round trip.
* **Under high parallel load it costs about half the throughput** (16 clients, uncontended: 21,310 →
  11,155 per second). The `write()` happens inside the
  LockManager critical section, so it lengthens the section every client has to pass through.
* **`--fsync` limits the server to about 50 operations per second**, whatever the number of clients.
  Every grant and release waits for one `fdatasync()` (about 10 ms on this virtual disk) while the
  mutex is held. This is the price of surviving a power cut. Group commit (one flush for many records)
  would remove most of it, and is listed as future work.
* **Recovery is fast.** A server that held 50,000 locks is listening again 152 ms after it was
  started. Most of that time is process start-up, reading 1.9 MB and writing the snapshot. One
  `RESUME` takes all 50,000 locks back in 54 ms.

**Note on absolute numbers.** These were measured in a later session than `results/BENCHMARK.md`.
In that session even `PING`, which never touches the lock table, took about 140 µs instead of 49 µs,
so the whole machine was slower. Only compare configurations measured in the *same* session, as in
the table above, where they were interleaved run by run.

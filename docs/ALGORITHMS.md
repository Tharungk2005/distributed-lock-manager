# Algorithms

Every algorithm below runs inside `LockManager` while holding its single mutex `mu_`. Each one is
therefore atomic with respect to all client threads. Source: `src/lock_manager.cpp`,
`src/wait_for_graph.cpp`.

## 1. Acquire: `LOCK r` (`LockManager::lock`)

```
lock(c, r):
    if r ∈ c.held:            reply ERR ALREADY_OWNER r        # not re-entrant
    if c.pending exists:      reply ERR ALREADY_WAITING ...    # one blocked request at a time
    L = locks[r]  (create if absent)
    if L.owner == none:                                         # free -> grant now
        L.owner = c ; c.held += r ; reply OK GRANTED r
    else:                                                       # busy -> enqueue (FIFO)
        seq = nextSeq++
        L.waiters.push_back(c, seq) ; c.pending = (r, seq, now)
        reply OK QUEUED r owner=L.owner position=|L.waiters|
        if detection enabled: detectAndRecover()                # a new edge c -> owner exists
```

`TRYLOCK` is the same without the queueing branch. A busy lock gives `ERR BUSY`.

No thread ever sleeps waiting for a lock. A "blocked" client is just an entry in a queue. That is why a
LOCK on a busy resource cannot freeze the server.

## 2. Release and hand-off: `UNLOCK r` (`unlock` → `releaseLocked`)

```
unlock(c, r):
    if r not in locks:          reply ERR NOT_HELD r
    if locks[r].owner != c:     reply ERR NOT_OWNER r owner=...    # ownership validation
    reply OK RELEASED r
    release(r)

release(r):                                   # also used by UNLOCKALL and disconnect cleanup
    L = locks[r] ; L.owner.held -= r ; L.owner = none
    if L.waiters empty:  erase locks[r]       # free locks are not stored
    else:
        w = L.waiters.pop_front()             # FIFO
        w.pending = none ; L.owner = w ; w.held += r
        deliver(w, EVENT GRANTED r waited_ms=...)
```

Release and hand-off happen in **one critical section**, so no third client can grab the lock between
them. A request that was cancelled, aborted or disconnected has already been removed from the queue, so a
**stale or duplicate grant is impossible**. Grants come only from popping the queue.

**Fairness.** The queue is FIFO, so a waiting client cannot be starved by later arrivals: it is
granted after at most (its position) releases. Test **E** checks the order with 3 waiters, test **J2** with 9.

## 3. Wait-for graph construction (`buildGraphLocked`)

Nodes are client sessions. For every held lock and every client in its queue, add one edge:

```
for each (r, L) in locks:
    for each waiter w in L.waiters:
        add edge  w --r--> L.owner        # "w waits for r, which L.owner holds"
```

The graph is **rebuilt from the real lock table every time**. It is never a separately maintained copy,
so it cannot become inconsistent with the table. Building is O(number of waiters).

**Why owner-only edges are enough.** In a FIFO queue a waiter also waits, indirectly, for the waiters
ahead of it. Any cycle through such an indirect edge "C waits behind B" still passes through B's own edge to the same
owner. Every waiter of lock r has an edge to r's owner, so the owner-only graph contains a cycle exactly
when the expanded graph does. Under exclusive locks, each waiting client has exactly **one**
blocker: the owner of the lock it waits for. A client waits for at most one lock, so each node has at most one
outgoing edge.

## 4. Cycle detection: three-colour DFS (`WaitForGraph::findCycle`)

```
colour[v] = WHITE for all v ; path = []
for each node s in increasing id:
    if colour[s] == WHITE and dfs(s): return cycle
return "no cycle"

dfs(u):
    colour[u] = GRAY                        # u is on the current DFS path
    for each edge e = (u -> v):
        if colour[v] == GRAY:               # back edge => cycle
            cycle = path from v to u, plus e
            return true
        if colour[v] == WHITE:
            path.push(e) ; if dfs(v): return true ; path.pop()
    colour[u] = BLACK                       # fully explored, no cycle through u
    return false
```

*GRAY* means "on the current recursion stack". Reaching a GRAY node means we came back to a node we
have not finished, which is the definition of a cycle. *BLACK* nodes are never re-explored, so each node and
each edge is processed once.

**Complexity:** O(V + E) time and O(V) memory, where V = clients involved and E = waiting requests.
Each client has at most one outgoing edge, so E ≤ V and detection is effectively **O(number of
clients)**. Unit test "2000-node chain" checks a long chain (acyclic, then closed into a 2000-node
cycle).

**When detection runs.** After every `LOCK` that gets queued. That is the only operation that
**adds** an edge: the new edge leaves the requester, which had no outgoing edge before. Releases, cancels,
aborts and disconnects only remove edges. A hand-off makes the new owner a node with *no* outgoing edge, so it
cannot close a cycle either. A new cycle can only appear at enqueue time, and it must pass through
the requester. Detection also re-runs after disconnect cleanup as a cheap extra check. This is
**event-driven, immediate detection**. There is no periodic timer, so a deadlock is resolved in the same critical section
that created it. Measured: the victim receives `EVENT ABORTED` a median of **55 µs** after sending the
cycle-closing `LOCK`, including the network round trip.

## 5. Recovery policy: abort the youngest waiting request

```
detectAndRecover():
    loop:
        g = buildGraph() ; cycle = g.findCycle()
        if no cycle: log graph "no cycle, deadlock resolved" ; return
        victim = node in cycle whose pending request has the LARGEST seq (youngest)
        remove victim's request from its lock's queue ; victim.pending = none
        deliver(victim, EVENT ABORTED r reason=DEADLOCK cycle=...)
        # loop: rebuild the graph and check again
```

**Why it always breaks the cycle.** Every node on a cycle has an outgoing edge, so every node is waiting.
The victim has exactly one pending request, which is its only outgoing edge. Removing it deletes an edge of
the cycle. The loop then rebuilds the graph from the table and re-checks it, which is the required "recompute
after recovery" step. It repeats until no cycle remains. With detection on every enqueue there is never more than
one cycle, so one iteration is enough in practice.

**Why "youngest"?**

* It is deterministic: request numbers are unique and increasing.
* The youngest request has waited the least, so aborting it wastes the least waiting time.
* With immediate detection, the youngest request is always the one that closed the cycle. The client
  whose action caused the deadlock is the one told about it, as a reply-like event to its own `LOCK`.

**What happens to the victim's held locks?** Nothing. The victim **keeps** them. The server does
not take away (pre-empt) a lock that a client may be using in a critical section, because that could
expose half-updated data. The victim is told `EVENT ABORTED ... You still hold your other locks`. It is
expected to back off: release (`UNLOCKALL`) and retry. This is like a database telling a transaction it was chosen
as a deadlock victim and must roll back.

Consequence: after recovery, the other members of the former cycle are still waiting, but they are **not
deadlocked**. They wait on an ordinary edge to the victim and continue when it releases.
Test **G** checks this: after the abort, B releases Y and A is granted Y. A misbehaving victim that never releases would keep
others waiting indefinitely. That is an ordinary long wait, not a deadlock, and lock leases are listed as future work.

**Detection vs prevention vs avoidance**

| Approach | Idea | In this project |
|---|---|---|
| Prevention | make a Coffman condition impossible (e.g. global lock ordering, no hold-and-wait) | **used inside the server** for its own mutexes (fixed lock order) |
| Avoidance | grant only if the state stays "safe" (Banker's algorithm), which needs maximum demands in advance | not used: clients do not declare their future requests |
| **Detection + recovery** | let deadlocks happen, find the cycle, break it | **used for client locks**: wait-for graph + DFS + victim abort |

## 6. Disconnect cleanup (`disconnectClient`)

```
disconnect(c):                         # idempotent: returns false if c already gone
    if c.pending: remove c from that lock's queue        # step 1: no grant can go to c
    for each r in c.held: release(r)                     # step 2: FIFO hand-off to next waiter
    erase c
    detectAndRecover()                                    # re-check (removing edges is safe)
```

The order matters. The pending request is withdrawn first, so none of the locks released in step 2 can
be handed to the dying client.

**How a disconnect is detected:**

* `recv()` returns 0: orderly close (FIN). This happens on `QUIT`, `close()`, **and when the OS kills a process**,
  because the kernel closes its sockets. Test **H** uses `kill -9` on a real `lock_client`.
* `recv()` returns -1 with `ECONNRESET`: abortive close (RST), e.g. a crash with unread data. Tests
  **I** and **I2** use `SO_LINGER{1,0}`.
* `send()` fails (`EPIPE`, or timeout via `SO_SNDTIMEO`): the writer shuts the socket down, which
  wakes the reader, which runs the same cleanup.

**Limitation (important).** If the client's *machine* loses power, or the network is cut, no FIN or RST
is ever sent. The server sees a silent, half-open connection and keeps the locks until something is
sent to that client and fails. TCP disconnect detection is therefore **not** perfect crash detection.
Production lock services (e.g. Chubby, ZooKeeper, etcd) use heartbeats and **leases** that expire.
This is listed as future work and is not implemented.

## 7. Complexity summary

| Operation | Time (n = held locks, q = queue length, V = clients) |
|---|---|
| LOCK (free) / TRYLOCK / UNLOCK without waiters | O(log n) |
| LOCK (busy) incl. detection | O(log n + V) |
| UNLOCK with hand-off | O(log n + log V) |
| CANCEL / remove pending request | O(q) |
| disconnect of a client holding h locks | O(h·log n + q + V) |
| STATUS | O(n + V + total waiters) |
| Cycle detection | O(V + E), E ≤ V |
## 8. Server crash recovery (`Journal`, `restore`, `resume`, `expireRecovered`)

Full design and safety argument: [CRASH_RECOVERY.md](CRASH_RECOVERY.md).

```
on grant(r, client):  journal.append("G r token(client)")     # before the client is told
on release(r):        journal.append("R r")

startup(dir):
    flock(dir/dlm.lock)                       # one server per state directory
    owners = {}; for line in journal:
        if crc(line) is wrong: discard it and every later line; break   # torn write
        G r t -> owners[r] = t ;  R r -> erase owners[r]
    epoch = header.epoch + 1
    write snapshot (E epoch + one G per owner) to tmp; fsync; rename(tmp, journal)
    for each token t in owners: create recovered session S(t) owning its locks
    deadline = now + grace

RESUME t from connection c:
    require c holds nothing and waits for nothing
    S = recovered session with token t, else ERR UNKNOWN_SESSION
    move every lock of S to c; c.token = t; delete S

every poll() wake-up:  if now >= deadline: cleanup(S) for every remaining recovered S
                       (= disconnect cleanup: FIFO hand-off to waiters)
```

| Operation | Time |
|---|---|
| journal append | O(1) + one `write()` (+ one `fdatasync()` with `--fsync`) |
| replay at start-up | O(R log n), R = records since the last snapshot (≤ 10,000 + n) |
| snapshot / compaction | O(n), n = owned locks; every 10,000 records |
| RESUME | O(C + h log n), C = sessions, h = locks of the session |

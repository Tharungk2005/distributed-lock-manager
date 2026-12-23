# DLM/1.0 Protocol Specification

The client and server talk over one TCP connection using a **line-based text protocol**.
It is simple enough to use by hand with `nc 127.0.0.1 5050`. The parser is in
`src/protocol.cpp` and the reply builders are in `protocol::reply`.

## 1. Framing (why it is needed)

TCP is a **byte stream**. It keeps byte order but not message boundaries. One `send()` can arrive as several
`recv()` calls, and several `send()`s can arrive in one `recv()`. The protocol therefore defines its own
message boundary:

* Every message is **one line terminated by `\n`**. A trailing `\r` is stripped, so `\r\n` also works.
* The receiver appends incoming bytes to a buffer and returns a message only when it finds `\n`
  (`net::LineReader::readLine`, `src/net.cpp`). This handles partial reads and several messages in
  one read.
* The sender loops until every byte is written (`net::sendAll`). This handles partial writes.
* **Maximum line length: 256 bytes** (client → server). A longer line is answered with
  `ERR LINE_TOO_LONG max=256`. The rest of that line is discarded up to the next `\n` without being buffered,
  and the connection stays usable.
* Only printable ASCII (0x20–0x7E) and TAB are accepted. Any other byte gives `ERR BAD_REQUEST`.
* Blank lines are ignored (no reply).
* Commands are case-insensitive (`lock X` = `LOCK X`). **Resource names are case-sensitive.**

## 2. Names

| Kind | Rule |
|---|---|
| resource | 1–64 characters from `A–Z a–z 0–9 _ - . :` |
| client name (`NAME`) | 1–32 characters from the same set |

## 3. Message classes (server → client)

| Prefix | Meaning |
|---|---|
| `OK ...` | success reply to the client's **previous** command |
| `ERR <CODE> ...` | error reply to the client's **previous** command |
| `EVENT ...` | asynchronous notification, not a reply to a command |

**Exactly one reply** (`OK` or `ERR`) is sent for every non-blank command, in command order.
`EVENT` lines can appear between replies. A client tells them apart by the first word.

Multi-line replies start with `OK STATUS <n>` or `OK HELP <n>` and are followed by exactly `n` lines.
The server writes the whole block as one unit, so an `EVENT` never appears inside the block.

**Ordering guarantee.** The server queues every message for a client while holding the
lock-manager mutex, at the moment the state change happens. Each client therefore receives its
messages in the order the state changes occurred. In particular, `OK QUEUED X` always arrives before the
`EVENT GRANTED X` or `EVENT ABORTED X` for that request.

## 4. Connection start

On connect, the server immediately sends:

```
EVENT WELCOME client=<id> protocol=DLM/1.0 session=<token> epoch=<n>
```

`<id>` is a unique session id. Ids are never reused while the server runs, which prevents a new session from being
confused with an old one. `<token>` is a random 64-bit session token (16 hex digits) and `<n>` is the
server's incarnation number. Both are used for crash recovery (§10). `epoch=0` means the server runs
without `--state-dir`, so nothing survives a crash.

If the server already has `--max-clients` sessions, it sends `ERR SERVER_FULL max_clients=<n>`
and closes the connection.

## 5. Commands

| Command | Successful reply | Possible errors |
|---|---|---|
| `LOCK <r>` | `OK GRANTED <r>` (lock was free), **or** `OK QUEUED <r> owner=<id> position=<n>` (see §6) | `ALREADY_OWNER <r>`, `ALREADY_WAITING <pending>` |
| `TRYLOCK <r>` | `OK GRANTED <r>` | `BUSY <r> owner=<id>`, `ALREADY_OWNER <r>` |
| `UNLOCK <r>` | `OK RELEASED <r>` | `NOT_OWNER <r> owner=<id>`, `NOT_HELD <r>` |
| `UNLOCKALL` | `OK RELEASED_ALL count=<n> locks=<a,b,…\|->` | – |
| `CANCEL [r]` | `OK CANCELLED <r>` | `NOT_WAITING <r\|->` |
| `RESUME <token>` | `OK RESUMED session=<token> count=<n> locks=<a,b,…\|->` (§10) | `UNKNOWN_SESSION <token>`, `RESUME_NOT_ALLOWED`, `PERSISTENCE_OFF` |
| `STATUS` | `OK STATUS <n>` + n lines (§7) | – |
| `NAME <label>` | `OK NAME <label>` | – |
| `PING` | `OK PONG` | – |
| `HELP` | `OK HELP <n>` + n lines | – |
| `QUIT` | `OK BYE`, then the server closes the connection | – |

Errors that any command can produce: `ERR UNKNOWN_COMMAND <word> (try HELP)`,
`ERR BAD_ARGS usage: <syntax>`, `ERR BAD_NAME <reason>`, `ERR BAD_REQUEST <reason>`,
`ERR LINE_TOO_LONG max=256`.

### Semantics

* Locks are **exclusive**: at most one owner at a time.
* Locks are **not re-entrant**: `LOCK X` while holding X gives `ERR ALREADY_OWNER X`.
* Only the owner may `UNLOCK`. Ownership belongs to the TCP session, so it ends when the
  connection ends.
* A client can have **at most one pending (queued) `LOCK`**. A second `LOCK` while waiting gives
  `ERR ALREADY_WAITING <r>`. `TRYLOCK`, `UNLOCK`, `UNLOCKALL`, `CANCEL`, `STATUS` and `PING` are still allowed
  while waiting.
* The wait queue of each lock is **FIFO**.

## 6. Blocking LOCK: QUEUED → EVENT

`LOCK` on a busy resource **never blocks the connection or any server thread**. The exchange is:

```
C: LOCK X
S: OK QUEUED X owner=1 position=2          <- reply: you are 2nd in line
      ... the client may send other commands (STATUS, CANCEL, ...) ...
S: EVENT GRANTED X waited_ms=1840          <- later: you now own X
```

Exactly **one** of these ends a queued request:

| Message | Cause |
|---|---|
| `EVENT GRANTED <r> waited_ms=<ms>` | the previous owner released the lock (or disconnected) and this request was first in line |
| `EVENT ABORTED <r> reason=DEADLOCK cycle=<path>` | the request was chosen as deadlock victim and removed from the queue. Example path: `1(A)-[Y]->2(B)-[X]->1(A)`, meaning "1 waits for Y held by 2, 2 waits for X held by 1" |
| `OK CANCELLED <r>` | the client sent `CANCEL` (this is the reply to that command) |

A victim of `ABORTED` **keeps every lock it already holds**. It should release them (for example
`UNLOCKALL`) and retry. See [ALGORITHMS.md](ALGORITHMS.md) §5.

The interactive client prints events as soon as they arrive. Its local `WAIT` command blocks until the
pending request is granted or aborted.

## 7. STATUS format

```
OK STATUS 8
server uptime_s=12 clients=2 locks_held=2 waiting=1 grants=3 deadlocks_detected=1 requests_aborted=1 detection=on persistence=off epoch=0 recovering=0
client id=1 name=A held=X waiting=Y state=connected
client id=2 name=B held=Y waiting=- state=connected
lock name=X owner=1 held_ms=5731 queue=-
lock name=Y owner=2 held_ms=5119 queue=1
edge from=1 to=2 resource=Y
cycle none
last_deadlock age_ms=3120 victim=2(B) resource=X path=1(A)-[Y]->2(B)-[X]->1(A)
```

* `server` line: `persistence=on|off` (is a journal kept?), `epoch` (incarnation number) and
  `recovering` (recovered sessions still waiting for `RESUME`).
* `client` lines: one per session. `state=recovered` marks a session restored from the journal after
  a crash. It has no connection yet, and its locks are reserved until it is resumed or the grace
  period ends.
* `lock` lines: one per **held** lock. Free locks are not stored. `queue` lists waiting client ids in FIFO
  order.
* `edge` lines: the current **wait-for graph**, rebuilt from the lock table for this reply.
* `cycle`: the result of running cycle detection on that graph now (`cycle none` or
  `cycle detected path=...`). With automatic detection on, this is always `none`. With
  `--no-deadlock-detection` it shows an unresolved deadlock.
* `last_deadlock`: the most recent deadlock the server detected and resolved: how long ago, the victim,
  the aborted request's lock, and the cycle. It reads `last_deadlock none` if no deadlock has happened yet.
  A deadlock is resolved in microseconds, too fast to see by polling, so this line is what lets
  `scripts/dashboard.py` show it.

## 8. Other server messages

| Message | When |
|---|---|
| `EVENT WARNING POTENTIAL_DEADLOCK order=<Y->X> conflicts=<X->Y>` | deadlock prediction (warn mode): your request takes locks in an order opposite to one learned earlier. Informational; the request itself continues normally |
| `ERR ORDER_VIOLATION <r> order=<..> conflicts=<..> hint=release_<h>_first` | prevent mode: the reply to a `LOCK` that would contradict a learned lock order. Nothing was queued; release `<h>` and take the locks in the learned order |
| `EVENT SHUTDOWN reason=server-stopping` | the server received SIGINT/SIGTERM. The connection closes right after |
| `ERR SERVER_FULL max_clients=<n>` | connection refused at accept time |

## 9. Example session (captured from a real run)

```
EVENT WELCOME client=2 protocol=DLM/1.0
NAME B                     -> OK NAME B
LOCK Y                     -> OK GRANTED Y
LOCK X                     -> OK QUEUED X owner=1 position=1
                              EVENT ABORTED X reason=DEADLOCK cycle=1(A)-[Y]->2(B)-[X]->1(A)
UNLOCKALL                  -> OK RELEASED_ALL count=1 locks=Y
QUIT                       -> OK BYE
```

## 10. Crash recovery: `RESUME`

Only used when the server runs with `--state-dir` (full design: [CRASH_RECOVERY.md](CRASH_RECOVERY.md)).

1. The client remembers the `session=<token>` from its `EVENT WELCOME`.
2. The server crashes. The client sees EOF or an error on its socket.
3. The server is restarted on the same state directory. It replays its journal, and the locks the
   crashed server had granted are now owned by *recovered sessions*. During the grace period
   (`--recovery-grace-ms`, default 10 s) they are reserved: `TRYLOCK` → `BUSY`, `LOCK` → `QUEUED`.
4. The client reconnects (new client id, new token in the new WELCOME). As its **first** command it sends:

```
RESUME c6bcfce1422cd98d    -> OK RESUMED session=c6bcfce1422cd98d count=2 locks=X,Y
```

From then on the connection owns X and Y again and keeps using the old token. A queued `LOCK` is
not recovered: the client sends it again. A session that is not resumed within the grace period
has its locks released to their waiters, and a later `RESUME` gets `ERR UNKNOWN_SESSION`.
`bin/lock_client --reconnect` performs steps 2–4 automatically.

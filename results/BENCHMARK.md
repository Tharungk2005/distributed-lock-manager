# Performance Evaluation

All numbers below come from real runs of `scripts/run_benchmark.py` on the machine described in
`benchmark_environment.txt`:

* Intel Core Ultra 7 258V, 8 logical CPUs, 15 GiB RAM
* Ubuntu 24.04 on WSL2 (kernel 6.6), g++ 13.3 `-O2`
* loopback TCP

The full table, with ranges across runs, is in [`benchmark_table.md`](benchmark_table.md).
Raw data: [`benchmark_summary.csv`](benchmark_summary.csv) (78 rows) and
[`benchmark_raw.csv`](benchmark_raw.csv) (140,000 individual samples from run 1). Console output:
[`benchmark_console_output.txt`](benchmark_console_output.txt).

## 1. Method

* **Load generator:** `bin/lock_bench` (C++). Each simulated client is a thread with **its own TCP
  connection**, so the server sees N independent sessions. All clients connect first, then start together
  at a barrier. Connection setup is excluded from the timings.
* **Clock:** `std::chrono::steady_clock` in the client. Latency is measured from just before `send()` of the request
  until the completing line has been received.
* **Server:** a **fresh** `lock_server --log-level error` for every configuration, so logging does not
  distort timings and no state carries over.
* **Configurations:** clients ∈ {1, 2, 4, 8, 16}. 2000 ops/client (ping, uncontended), 500
  ops/client (contended), 500 deadlock cycles. **3 repetitions** of everything. Reported values are
  the median across the 3 runs.
* **Percentiles:** nearest-rank method over all samples of a run.
* **Errors:** 0 client errors in all 48 runs.

### Metrics

| Metric | Definition |
|---|---|
| `ping_rtt` | `PING` → `OK PONG`. Network + thread wake-up baseline; does not touch the lock table |
| uncontended `acquire` | `LOCK r` → `OK GRANTED r`, where every client uses **its own** resource (never waits) |
| contended `acquire` | `LOCK shared` → `OK GRANTED` **or** `OK QUEUED` … `EVENT GRANTED`. All clients use **one** resource, so this **includes time spent waiting in the queue** |
| `release` | `UNLOCK r` → `OK RELEASED r` |
| `deadlock_resolution` | two connections build the A/B deadlock repeatedly; time from the victim's cycle-closing `LOCK` to its `EVENT ABORTED` (detection + recovery + round trip) |
| throughput | completed requests ÷ wall time over all clients. One request = one full LOCK+UNLOCK cycle (one PING in ping mode; one whole deadlock scenario in deadlock mode) |

## 2. Results (median of 3 runs)

| Clients | PING p50 (µs) | Uncontended LOCK p50 / p95 (µs) | Uncontended cycles/s | Contended LOCK p50 / p95 (µs) | Contended cycles/s |
|---:|---:|---:|---:|---:|---:|
| 1 | 49.1 | 59.7 / 80.1 | 8,300 | 57.8 / 81.9 | 8,171 |
| 2 | 56.1 | 55.5 / 83.2 | 16,404 | 61.0 / 124.3 | 14,925 |
| 4 | 79.8 | 91.4 / 174.7 | 19,932 | 240.1 / 342.4 | 12,319 |
| 8 | 11.2 | 111.4 / 343.0 | 27,166 | 583.9 / 787.8 | 11,800 |
| 16 | 16.0 | 147.0 / 847.3 | 27,665 | 1295.0 / 1662.8 | 11,197 |

Deadlock resolution (2 clients, 1500 samples): **median 55.1 µs, p95 67.7 µs, p99 90.9 µs**.
Contended `release` stays at 56–74 µs median at every client count.

![latency](latency_vs_clients.png)
![throughput](throughput_vs_clients.png)
![cdf](latency_cdf.png)

## 3. Discussion

1. **A remote lock costs about one network round trip.** An uncontended LOCK (59.7 µs) is only ~10 µs
   slower than a PING (49.1 µs). Most of the cost is the TCP round trip and the thread wake-ups on
   both sides, not the lock table. For comparison, an uncontended local `pthread_mutex_lock` takes tens of
   *nanoseconds*. A centralised lock service is roughly 1000× more expensive per operation, which is why it
   should guard coarse-grained resources, not tight loops.

2. **Uncontended scaling flattens at about 27,000 cycles/s.** Throughput grows from 8.3 k (1 client) to 27.2 k
   (8 clients), then stays flat at 16. Every operation passes through **one global mutex**, and on one
   8-CPU machine the 16 load-generator threads compete for the same cores as the 32 server threads they
   cause. Tail latency shows this queueing: p95 rises from 80 µs to 847 µs.

3. **One hot lock is a serial bottleneck.** With every client on one resource, contended throughput is about
   **11–12 k cycles/s regardless of client count (≥ 4)**. Ownership passes one client at a time, and each
   hand-off needs the holder's UNLOCK round trip plus the grant notification. The median wait grows linearly
   with the number of competitors: at 16 clients a request waits for ~15 others, and
   1295 µs / 15 ≈ **86 µs per hand-off**, consistent with one round trip. `release` stays cheap (56–74 µs)
   because releasing never waits.

4. **Deadlock handling is cheap at this scale.** From the cycle-closing request to the victim's notification
   takes 55 µs median, essentially the same as a normal LOCK round trip. With detection on every enqueue, the
   DFS visits only the clients in the graph, here 2.

5. **Observed anomaly, PING faster at ≥ 8 clients.** Median PING drops from ~50–80 µs to 11–16 µs when
   8 or 16 clients are active. We did **not** investigate this. A plausible hypothesis is that with many
   busy threads the CPUs rarely go idle, so the cost of waking a sleeping core/thread (idle-state exit,
   cross-core wake-up) disappears, and readers often find data already waiting in `recv()`. Lock
   operations do not show the effect because they serialise on the global mutex.

6. **Logging inside a critical section (found during development).** With the first, synchronous logger
   writing to a slow file system (the Windows drive under WSL), mean uncontended latency was **860 µs**
   (p99 22.4 ms), against **54 µs** when logging to `/tmp`. Switching to the asynchronous logger brought it
   to **70 µs** with full INFO logging to the slow drive. These were single development runs (1 client,
   2000 ops), recorded during development, not part of `benchmark_summary.csv`.

## 4. Limitations of this benchmark

* **Loopback only.** There is no real network latency. On a LAN (typically 100–500 µs RTT) the network would dominate
  every number above.
* **Load generator and server share the same 8 CPUs**, so client CPU use affects server results.
* The machine is a **WSL2 virtual machine** on a laptop. Turbo/power management and Windows background
  activity add noise. Run-to-run ranges are given in `benchmark_table.md`, and run 3 was visibly slower.
* **Zero hold time:** clients release immediately. The benchmark measures lock-service overhead, not
  an application workload.
* Up to 16 clients only. The thread-per-client design is not intended for thousands of clients.
## Cost of server crash recovery (journal)

Measured separately with `python3 scripts/run_persistence_benchmark.py`
([`persistence_benchmark.md`](persistence_benchmark.md), `persistence_overhead.png`). Three
configurations were interleaved run by run in one session. That session was slower overall (PING
≈ 140 µs instead of 49 µs), so compare the columns with each other, not with the tables above.

| Workload, clients | No journal | Journal | Journal + `--fsync` |
|---|---:|---:|---:|
| uncontended, 1 | 2,182 | 2,327 | 49 |
| uncontended, 4 | 11,797 | 9,141 | 53 |
| uncontended, 16 | 21,310 | 11,155 | 54 |
| contended, 1 | 2,180 | 2,038 | 51 |
| contended, 4 | 4,222 | 4,262 | 52 |
| contended, 16 | 6,620 | 6,348 | 51 |

| Locks held at the crash | Journal size | Restart until listening (incl. replay + snapshot) | RESUME of all locks | Recovered |
|---:|---:|---:|---:|---:|
| 100 | 3.5 KB | 47 ms | 0.3 ms | 100 |
| 1,000 | 36 KB | 65 ms | 1.0 ms | 1,000 |
| 10,000 | 369 KB | 85 ms | 7.7 ms | 10,000 |
| 50,000 | 1.9 MB | 152 ms | 53.5 ms | 50,000 |

The journal is almost free at low concurrency and halves throughput with 16 parallel clients, because
the `write()` happens inside the global critical section. `--fsync` limits the server to about 50
operations/s. Recovery of 50,000 locks takes about 150 ms.

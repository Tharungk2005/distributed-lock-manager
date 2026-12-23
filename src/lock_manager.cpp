#include "lock_manager.hpp"

#include <algorithm>
#include <cstdio>
#include <iterator>
#include <random>
#include <sstream>

#include "logger.hpp"
#include "protocol.hpp"

namespace dlm {

namespace reply = protocol::reply;

namespace {

std::string joinNames(const std::set<std::string>& names) {
    std::string out;
    for (const auto& n : names) out += (out.empty() ? "" : ",") + n;
    return out.empty() ? "-" : out;
}

}  // namespace

LockManager::LockManager(MessageSink& sink, LockManagerOptions options, Journal* journal)
    : sink_(sink), options_(options), startedAt_(Clock::now()), journal_(journal) {
    std::random_device rd;
    tokenState_ = (static_cast<std::uint64_t>(rd()) << 32) ^ rd() ^
                  static_cast<std::uint64_t>(Clock::now().time_since_epoch().count());
}

// ---------------------------------------------------------------------------
// Client lifecycle
// ---------------------------------------------------------------------------

std::string LockManager::registerClient(ClientId id) {
    std::lock_guard<std::mutex> guard(mu_);
    ClientInfo info;
    info.id = id;
    info.token = newTokenLocked();
    const std::string token = info.token;
    clients_.emplace(id, std::move(info));
    return token;
}

bool LockManager::disconnectClient(ClientId id) {
    std::lock_guard<std::mutex> guard(mu_);
    const auto cit = clients_.find(id);
    if (cit == clients_.end()) return false;  // already cleaned up
    stats_.disconnectCleanups++;
    cleanupClientLocked(cit);
    return true;
}

// Withdraws the client's pending request, releases its locks (handing each
// to the next waiter) and forgets the client. Used for disconnects and for
// recovered sessions whose grace period ended.
void LockManager::cleanupClientLocked(std::map<ClientId, ClientInfo>::iterator cit) {
    ClientInfo& client = cit->second;
    const ClientId id = client.id;
    const std::string who = label(id);

    LOG_INFO("Cleanup for client " << who << ": holds [" << joinNames(client.held)
                                   << "], waiting for "
                                   << (client.pending ? client.pending->resource : "nothing"));

    // 1. Withdraw the pending request first, so none of the locks released
    //    below can be handed to this (dead) client.
    if (client.pending) {
        const std::string resource = client.pending->resource;
        removePendingLocked(client);
        LOG_INFO("  cleanup: removed pending request of client " << who << " from the queue of lock "
                                                                  << resource);
    }
    // 2. Release every held lock; each one goes to its next FIFO waiter.
    const std::vector<std::string> held(client.held.begin(), client.held.end());
    for (const std::string& resource : held) {
        LOG_INFO("  cleanup: releasing lock " << resource << " held by "
                                              << (client.recovered ? "unclaimed recovered session "
                                                                   : "disconnected client ")
                                              << who);
        stats_.locksFreedByCleanup++;
        releaseLocked(locks_.find(resource));
    }
    clients_.erase(cit);

    // Removing edges cannot create a cycle, but running the detector keeps the
    // rule simple: the graph is always checked after the lock table changes.
    if (options_.deadlockDetection) detectAndRecoverLocked();
    verifyLocked("DISCONNECT");
    LOG_INFO("  cleanup for client " << who << " complete (" << held.size()
                                     << " lock(s) released)");
}

// 16 hex digits from a splitmix64 sequence seeded with std::random_device:
// hard for one client to guess another client's token.
std::string LockManager::newTokenLocked() {
    std::uint64_t z = (tokenState_ += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    z ^= z >> 31;
    char hex[17];
    std::snprintf(hex, sizeof hex, "%016llx", static_cast<unsigned long long>(z));
    return hex;
}

// ---------------------------------------------------------------------------
// Crash recovery
// ---------------------------------------------------------------------------

ClientId LockManager::restore(const RecoveredState& state, ClientId firstId,
                              std::chrono::milliseconds gracePeriod) {
    std::lock_guard<std::mutex> guard(mu_);
    std::map<std::string, ClientId> byToken;
    ClientId next = firstId;
    for (const auto& [resource, token] : state.owners) {
        const auto [it, inserted] = byToken.emplace(token, next);
        if (inserted) {
            ClientInfo info;
            info.id = next++;
            info.token = token;
            info.recovered = true;
            const auto name = state.names.find(token);
            if (name != state.names.end()) info.name = name->second;
            clients_.emplace(info.id, std::move(info));
            stats_.sessionsRecovered++;
        }
        ClientInfo& client = clients_.at(it->second);
        LockState& lock = locks_[resource];
        // Not journaled again: the journal's startup snapshot already says so.
        lock.owner = client.id;
        lock.acquiredAt = Clock::now();
        client.held.insert(resource);
    }
    recoveredLeft_ = byToken.size();
    recoveryDeadline_ = Clock::now() + gracePeriod;
    for (const auto& [token, id] : byToken) {
        LOG_INFO("Recovered session " << label(id) << " (token " << token << ") owns ["
                                      << joinNames(clients_.at(id).held)
                                      << "] - reserved until it sends RESUME or the grace period ends");
    }
    verifyLocked("RESTORE");
    return next;
}

std::size_t LockManager::expireRecovered(bool all) {
    std::lock_guard<std::mutex> guard(mu_);
    if (recoveredLeft_ == 0) return 0;
    if (!all && Clock::now() < recoveryDeadline_) return 0;
    std::size_t expired = 0;
    for (auto it = clients_.begin(); it != clients_.end();) {
        const auto next = std::next(it);
        if (it->second.recovered) {
            LOG_INFO((all ? "Shutdown" : "Grace period over") << ": recovered session "
                     << label(it->first) << " did not RESUME; releasing its locks");
            recoveredLeft_--;
            cleanupClientLocked(it);  // erases `it` only
            ++expired;
        }
        it = next;
    }
    stats_.sessionsExpired += expired;
    return expired;
}

long long LockManager::recoveryRemainingMs() const {
    std::lock_guard<std::mutex> guard(mu_);
    if (recoveredLeft_ == 0) return -1;
    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(recoveryDeadline_ -
                                                                            Clock::now())
                          .count();
    return left > 0 ? left : 0;
}

bool LockManager::resume(ClientId id, const std::string& token) {
    std::lock_guard<std::mutex> guard(mu_);
    ClientInfo* client = findClientLocked(id);
    if (client == nullptr) return false;
    if (journal_ == nullptr) {
        reply(id, reply::error("PERSISTENCE_OFF", "server was started without --state-dir"));
        return false;
    }
    if (!client->held.empty() || client->pending) {
        // Merging two sets of locks would be confusing: RESUME comes first.
        reply(id, reply::error("RESUME_NOT_ALLOWED", "send RESUME before taking any lock"));
        return false;
    }
    const auto rit = std::find_if(clients_.begin(), clients_.end(), [&](const auto& entry) {
        return entry.second.recovered && entry.second.token == token;
    });
    if (rit == clients_.end()) {
        // Never existed, already resumed, held nothing at the crash, or the
        // grace period is over (its locks may belong to someone else now).
        reply(id, reply::error("UNKNOWN_SESSION", token));
        LOG_INFO("Client " << label(id) << " tried to RESUME unknown session " << token);
        return false;
    }
    ClientInfo old = std::move(rit->second);
    clients_.erase(rit);
    recoveredLeft_--;
    // Hand the reserved locks to this connection. Waiters queued behind
    // them stay queued; they now wait for `id`.
    for (const std::string& resource : old.held) {
        locks_.at(resource).owner = id;
        client->held.insert(resource);
    }
    client->token = old.token;
    if (client->name.empty()) client->name = old.name;
    if (!client->name.empty()) journal_->recordName(client->token, client->name);
    stats_.sessionsResumed++;
    const std::vector<std::string> held(old.held.begin(), old.held.end());
    reply(id, reply::resumed(token, held));
    LOG_INFO("Client " << label(id) << " RESUMED session " << token << " (was client " << old.id
                       << ") and got back [" << joinNames(client->held) << "]");
    verifyLocked("RESUME");
    return true;
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

LockOutcome LockManager::lock(ClientId id, const std::string& resource) {
    std::lock_guard<std::mutex> guard(mu_);
    ClientInfo* client = findClientLocked(id);
    if (client == nullptr) return LockOutcome::Error;

    if (client->held.count(resource)) {  // locks are not re-entrant
        reply(id, reply::error("ALREADY_OWNER", resource));
        return LockOutcome::Error;
    }
    if (client->pending) {  // a blocked client waits for one thing at a time
        reply(id, reply::error("ALREADY_WAITING", client->pending->resource));
        return LockOutcome::Error;
    }
    // Deadlock prediction: learn "held -> resource" and check it against the
    // orders learned before. May refuse the request in Prevent mode.
    if (!checkLockOrderLocked(*client, resource)) {
        verifyLocked("LOCK");
        return LockOutcome::Refused;
    }

    LockState& lock = locks_[resource];  // creates an entry if the lock is free
    if (lock.owner == kNoClient) {
        grantLocked(resource, lock, *client);
        stats_.immediateGrants++;
        reply(id, reply::granted(resource));
        LOG_INFO("Client " << label(id) << " acquired lock " << resource);
        verifyLocked("LOCK");
        return LockOutcome::Granted;
    }

    // The lock is busy: append to the FIFO wait queue. No thread blocks here;
    // the client is notified with EVENT GRANTED when its turn comes.
    const std::uint64_t seq = nextSeq_++;
    lock.waiters.push_back(Waiter{id, seq});
    client->pending = PendingRequest{resource, seq, Clock::now()};
    stats_.queuedRequests++;
    reply(id, reply::queued(resource, lock.owner, lock.waiters.size()));
    LOG_INFO("Client " << label(id) << " waiting for lock " << resource << " (held by "
                       << label(lock.owner) << ", queue position " << lock.waiters.size()
                       << ", request #" << seq << ")");

    // A new wait edge (id -> owner) was added: this is the only moment a new
    // cycle can appear, so run detection now.
    if (options_.deadlockDetection) detectAndRecoverLocked();
    verifyLocked("LOCK");
    return client->pending ? LockOutcome::Queued : LockOutcome::Aborted;
}

LockOutcome LockManager::tryLock(ClientId id, const std::string& resource) {
    std::lock_guard<std::mutex> guard(mu_);
    ClientInfo* client = findClientLocked(id);
    if (client == nullptr) return LockOutcome::Error;

    if (client->held.count(resource)) {
        reply(id, reply::error("ALREADY_OWNER", resource));
        return LockOutcome::Error;
    }
    const auto it = locks_.find(resource);
    if (it != locks_.end()) {  // in locks_ means owned by someone
        reply(id, reply::error("BUSY", resource + " owner=" + std::to_string(it->second.owner)));
        LOG_INFO("Client " << label(id) << " TRYLOCK " << resource << " failed (held by "
                           << label(it->second.owner) << ")");
        return LockOutcome::Busy;
    }
    LockState& lock = locks_[resource];
    grantLocked(resource, lock, *client);
    stats_.immediateGrants++;
    reply(id, reply::granted(resource));
    LOG_INFO("Client " << label(id) << " acquired lock " << resource << " (TRYLOCK)");
    verifyLocked("TRYLOCK");
    return LockOutcome::Granted;
}

bool LockManager::unlock(ClientId id, const std::string& resource) {
    std::lock_guard<std::mutex> guard(mu_);
    if (findClientLocked(id) == nullptr) return false;

    const auto it = locks_.find(resource);
    if (it == locks_.end()) {
        reply(id, reply::error("NOT_HELD", resource));
        return false;
    }
    if (it->second.owner != id) {  // ownership validation
        reply(id, reply::error("NOT_OWNER",
                               resource + " owner=" + std::to_string(it->second.owner)));
        LOG_WARN("Client " << label(id) << " tried to release lock " << resource << " owned by "
                           << label(it->second.owner) << " - rejected");
        return false;
    }
    LOG_INFO("Client " << label(id) << " released lock " << resource);
    releaseLocked(it);  // journaled first, then the client is told
    reply(id, reply::released(resource));
    verifyLocked("UNLOCK");
    return true;
}

std::size_t LockManager::unlockAll(ClientId id) {
    std::lock_guard<std::mutex> guard(mu_);
    ClientInfo* client = findClientLocked(id);
    if (client == nullptr) return 0;
    const std::vector<std::string> held(client->held.begin(), client->held.end());
    for (const std::string& resource : held) {
        LOG_INFO("Client " << label(id) << " released lock " << resource << " (UNLOCKALL)");
        releaseLocked(locks_.find(resource));
    }
    reply(id, reply::releasedAll(held));
    verifyLocked("UNLOCKALL");
    return held.size();
}

bool LockManager::cancel(ClientId id, const std::string& resource) {
    std::lock_guard<std::mutex> guard(mu_);
    ClientInfo* client = findClientLocked(id);
    if (client == nullptr) return false;
    if (!client->pending || (!resource.empty() && resource != client->pending->resource)) {
        reply(id, reply::error("NOT_WAITING", resource.empty() ? "-" : resource));
        return false;
    }
    const std::string waitedFor = client->pending->resource;
    removePendingLocked(*client);
    stats_.requestsCancelled++;
    reply(id, reply::cancelled(waitedFor));
    LOG_INFO("Client " << label(id) << " cancelled its request for lock " << waitedFor);
    verifyLocked("CANCEL");
    return true;
}

void LockManager::setName(ClientId id, const std::string& name) {
    std::lock_guard<std::mutex> guard(mu_);
    ClientInfo* client = findClientLocked(id);
    if (client == nullptr) return;
    client->name = name;
    if (journal_) journal_->recordName(client->token, name);
    reply(id, reply::named(name));
    LOG_INFO("Client " << id << " is named '" << name << "'");
}

void LockManager::sendStatus(ClientId id) {
    std::lock_guard<std::mutex> guard(mu_);
    reply(id, reply::multiLine("STATUS", statusLinesLocked()));
}

// ---------------------------------------------------------------------------
// Core state transitions (mu_ held)
// ---------------------------------------------------------------------------

LockManager::ClientInfo* LockManager::findClientLocked(ClientId id) {
    const auto it = clients_.find(id);
    return it == clients_.end() ? nullptr : &it->second;
}

void LockManager::grantLocked(const std::string& resource, LockState& lock,
                              ClientInfo& client) {
    lock.owner = client.id;
    lock.acquiredAt = Clock::now();
    client.held.insert(resource);
    // Write-ahead rule: on disk before the caller queues "GRANTED".
    if (journal_) journal_->recordGrant(resource, client.token);
}

// Release the lock `it` from its current owner and hand it to the first
// waiter in FIFO order. Release and hand-off happen in one critical section,
// so no other client can "steal" the lock in between.
void LockManager::releaseLocked(LockMap::iterator it) {
    const std::string resource = it->first;
    LockState& lock = it->second;
    clients_.at(lock.owner).held.erase(resource);
    lock.owner = kNoClient;
    stats_.releases++;
    if (journal_) journal_->recordRelease(resource);

    if (lock.waiters.empty()) {
        locks_.erase(it);  // free locks are not kept in the table
        return;
    }
    const Waiter next = lock.waiters.front();
    lock.waiters.pop_front();
    ClientInfo& nextClient = clients_.at(next.client);
    const long long waitedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                   Clock::now() - nextClient.pending->since)
                                   .count();
    nextClient.pending.reset();
    grantLocked(resource, lock, nextClient);
    stats_.handoffGrants++;
    sink_.deliver(nextClient.id, reply::eventGranted(resource, waitedMs));
    LOG_INFO("Lock " << resource << " granted to client " << label(nextClient.id) << " (waited "
                     << waitedMs << " ms, FIFO queue now " << lock.waiters.size() << ")");
}

void LockManager::removePendingLocked(ClientInfo& client) {
    const auto it = locks_.find(client.pending->resource);
    if (it != locks_.end()) {
        auto& q = it->second.waiters;
        q.erase(std::remove_if(q.begin(), q.end(),
                               [&](const Waiter& w) { return w.client == client.id; }),
                q.end());
    }
    client.pending.reset();
}

// ---------------------------------------------------------------------------
// Hold timeout (lease)
// ---------------------------------------------------------------------------

std::size_t LockManager::expireHolds() {
    std::lock_guard<std::mutex> guard(mu_);
    if (options_.holdTimeoutMs <= 0) return 0;
    const auto now = Clock::now();
    const auto limit = std::chrono::milliseconds(options_.holdTimeoutMs);
    std::vector<std::string> expired;
    for (const auto& [resource, lock] : locks_) {
        if (now - lock.acquiredAt < limit) continue;
        if (clients_.at(lock.owner).recovered) continue;  // the recovery grace period applies
        expired.push_back(resource);
    }
    for (const std::string& resource : expired) {
        const auto it = locks_.find(resource);
        const ClientId owner = it->second.owner;
        const long long heldMs =
            std::chrono::duration_cast<std::chrono::milliseconds>(now - it->second.acquiredAt).count();
        stats_.holdsExpired++;
        LOG_WARN("Hold timeout: lock " << resource << " held by client " << label(owner) << " for "
                 << heldMs << " ms (limit " << options_.holdTimeoutMs << " ms) - released");
        sink_.deliver(owner, reply::eventExpired(resource, heldMs));
        releaseLocked(it);  // hand-off to the next waiter, as for UNLOCK
    }
    if (!expired.empty()) verifyLocked("HOLD_TIMEOUT");
    return expired.size();
}

long long LockManager::nextHoldExpiryMs() const {
    std::lock_guard<std::mutex> guard(mu_);
    if (options_.holdTimeoutMs <= 0 || locks_.empty()) return -1;
    const auto now = Clock::now();
    long long best = -1;
    for (const auto& [resource, lock] : locks_) {
        (void)resource;
        const long long left =
            options_.holdTimeoutMs -
            std::chrono::duration_cast<std::chrono::milliseconds>(now - lock.acquiredAt).count();
        const long long clipped = left > 0 ? left : 0;
        if (best < 0 || clipped < best) best = clipped;
    }
    return best;
}

// ---------------------------------------------------------------------------
// Deadlock prediction by lock-order learning (mu_ held)
// ---------------------------------------------------------------------------

// A client that holds X and asks for Y teaches the server the order X -> Y.
// A deadlock needs a cycle of such "hold one, want the next" steps, so if the
// learned orders already contain Y -> ... -> X, two clients following the
// two orders at the same moment could deadlock - even if it has never
// happened yet. Detection (below) only reacts after the cycle exists; this
// check reacts the first time the dangerous pattern appears.
// TRYLOCK is not checked: a request that never waits cannot cause a deadlock.
// Returns false if the request was refused (Prevent mode); the reply is sent.
bool LockManager::checkLockOrderLocked(ClientInfo& client, const std::string& resource) {
    if (options_.prediction == PredictionMode::Off || client.held.empty()) return true;
    const std::string who = label(client.id);
    for (const std::string& held : client.held) {
        std::vector<std::string> path;  // resource -> ... -> held, learned earlier
        if (!orderPathLocked(resource, held, path)) continue;
        const std::string order = held + "->" + resource;
        std::string conflict;
        for (std::size_t i = 0; i < path.size(); ++i) conflict += (i ? "->" : "") + path[i];
        const std::string teacher = order_[path[0]][path[1]];
        if (options_.prediction == PredictionMode::Prevent) {
            stats_.orderViolationsRefused++;
            lastPrediction_ = LastPrediction{order, conflict, who, true, Clock::now()};
            reply(client.id, reply::error("ORDER_VIOLATION", resource + " order=" + order +
                                                                 " conflicts=" + conflict +
                                                                 " hint=release_" + held + "_first"));
            LOG_WARN("PREDICTED DEADLOCK prevented: client " << who << " holds " << held
                     << " and requests " << resource << " (order " << order << "), but the order "
                     << conflict << " was learned from client " << teacher << " - request refused");
            return false;
        }
        if (warned_.insert({held, resource}).second) {
            stats_.potentialDeadlocks++;
            lastPrediction_ = LastPrediction{order, conflict, who, false, Clock::now()};
            sink_.deliver(client.id, reply::eventWarning(order, conflict));
            LOG_WARN("POTENTIAL DEADLOCK predicted: client " << who << " locks in the order "
                     << order << " but client " << teacher << " locked in the order " << conflict
                     << " - if both run at the same time they deadlock");
        }
    }
    for (const std::string& held : client.held) {  // learn the new order(s)
        if (order_[held].emplace(resource, who).second) ++orderEdges_;
    }
    return true;
}

// Breadth-first search in the lock-order graph. On success `path` holds the
// lock names from `from` to `to`.
bool LockManager::orderPathLocked(const std::string& from, const std::string& to,
                                  std::vector<std::string>& path) const {
    std::map<std::string, std::string> parent{{from, ""}};
    std::deque<std::string> todo{from};
    while (!todo.empty()) {
        const std::string node = todo.front();
        todo.pop_front();
        const auto it = order_.find(node);
        if (it == order_.end()) continue;
        for (const auto& [next, teacher] : it->second) {
            (void)teacher;
            if (parent.count(next)) continue;
            parent[next] = node;
            if (next == to) {
                for (std::string n = to; !n.empty(); n = parent[n]) path.insert(path.begin(), n);
                return true;
            }
            todo.push_back(next);
        }
    }
    return false;
}

// ---------------------------------------------------------------------------
// Deadlock detection and recovery (mu_ held)
// ---------------------------------------------------------------------------

WaitForGraph LockManager::buildGraphLocked() const {
    // For every lock, every waiter waits for the current owner.
    WaitForGraph graph;
    for (const auto& [resource, lock] : locks_) {
        for (const Waiter& w : lock.waiters) graph.addEdge(w.client, lock.owner, resource);
    }
    return graph;
}

// Recovery policy (used consistently everywhere):
//   Abort the YOUNGEST pending request in the cycle (largest request number).
//   That request is removed from its wait queue and its client receives
//   "EVENT ABORTED <resource> reason=DEADLOCK cycle=...". The victim keeps
//   all locks it already holds; it is expected to release them (e.g. with
//   UNLOCKALL) and retry later. Because each client has at most one pending
//   request, removing it deletes the victim's only outgoing edge, which
//   breaks the cycle.
void LockManager::detectAndRecoverLocked() {
    bool recovered = false;
    for (;;) {
        const WaitForGraph graph = buildGraphLocked();
        const std::vector<WaitEdge> cycle = graph.findCycle();
        if (cycle.empty()) {
            if (recovered) {
                LOG_INFO("  wait-for graph after recovery: " << describeGraph(graph)
                                                             << "  => no cycle, deadlock resolved");
            }
            return;
        }
        stats_.deadlocksDetected++;
        LOG_WARN("DEADLOCK detected! cycle: " << describeCycle(cycle, false));
        LOG_WARN("  wait-for graph: " << describeGraph(graph));

        ClientInfo* victim = nullptr;
        for (const WaitEdge& e : cycle) {
            ClientInfo& c = clients_.at(e.from);
            if (c.pending && (victim == nullptr || c.pending->seq > victim->pending->seq)) {
                victim = &c;
            }
        }
        if (victim == nullptr) {  // impossible: every node in a cycle is waiting
            LOG_ERROR("  no victim found in cycle - recovery skipped");
            return;
        }
        const std::string resource = victim->pending->resource;
        const std::uint64_t seq = victim->pending->seq;
        const std::string path = describeCycle(cycle, true);
        removePendingLocked(*victim);
        stats_.requestsAborted++;
        lastDeadlock_ = LastDeadlock{path, label(victim->id), resource, Clock::now()};
        sink_.deliver(victim->id, reply::eventAborted(resource, path));
        LOG_WARN("  RECOVERY: aborted request #" << seq << " of client " << label(victim->id)
                                                 << " for lock " << resource
                                                 << " (youngest request in the cycle); client "
                                                 << label(victim->id) << " keeps its locks ["
                                                 << joinNames(victim->held) << "]");
        recovered = true;
    }
}

// ---------------------------------------------------------------------------
// Introspection
// ---------------------------------------------------------------------------

ClientId LockManager::ownerOf(const std::string& resource) const {
    std::lock_guard<std::mutex> guard(mu_);
    const auto it = locks_.find(resource);
    return it == locks_.end() ? kNoClient : it->second.owner;
}

std::vector<ClientId> LockManager::waitersOf(const std::string& resource) const {
    std::lock_guard<std::mutex> guard(mu_);
    std::vector<ClientId> out;
    const auto it = locks_.find(resource);
    if (it != locks_.end())
        for (const Waiter& w : it->second.waiters) out.push_back(w.client);
    return out;
}

WaitForGraph LockManager::buildWaitForGraph() const {
    std::lock_guard<std::mutex> guard(mu_);
    return buildGraphLocked();
}

LockManagerStats LockManager::stats() const {
    std::lock_guard<std::mutex> guard(mu_);
    return stats_;
}

std::vector<std::string> LockManager::statusLines() const {
    std::lock_guard<std::mutex> guard(mu_);
    return statusLinesLocked();
}

bool LockManager::checkInvariants(std::string* problem) const {
    std::lock_guard<std::mutex> guard(mu_);
    return checkInvariantsLocked(problem);
}

std::vector<std::string> LockManager::statusLinesLocked() const {
    std::vector<std::string> lines;
    std::size_t waiting = 0;
    for (const auto& entry : clients_) waiting += entry.second.pending ? 1 : 0;
    const auto uptime =
        std::chrono::duration_cast<std::chrono::seconds>(Clock::now() - startedAt_).count();
    {
        std::ostringstream s;
        s << "server uptime_s=" << uptime << " clients=" << clients_.size()
          << " locks_held=" << locks_.size() << " waiting=" << waiting
          << " grants=" << (stats_.immediateGrants + stats_.handoffGrants)
          << " deadlocks_detected=" << stats_.deadlocksDetected
          << " requests_aborted=" << stats_.requestsAborted
          << " detection=" << (options_.deadlockDetection ? "on" : "off")
          << " persistence=" << (journal_ ? "on" : "off")
          << " epoch=" << (journal_ ? journal_->epoch() : 0)
          << " recovering=" << recoveredLeft_
          << " hold_timeout_ms=" << options_.holdTimeoutMs
          << " holds_expired=" << stats_.holdsExpired;
        lines.push_back(s.str());
    }
    for (const auto& [id, c] : clients_) {
        std::ostringstream s;
        s << "client id=" << id << " name=" << (c.name.empty() ? "-" : c.name)
          << " held=" << joinNames(c.held)
          << " waiting=" << (c.pending ? c.pending->resource : "-")
          << " state=" << (c.recovered ? "recovered" : "connected");
        lines.push_back(s.str());
    }
    for (const auto& [resource, lock] : locks_) {
        std::ostringstream s;
        s << "lock name=" << resource << " owner=" << lock.owner << " held_ms="
          << std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() -
                                                                   lock.acquiredAt)
                 .count()
          << " queue=";
        if (lock.waiters.empty()) s << "-";
        for (std::size_t i = 0; i < lock.waiters.size(); ++i)
            s << (i ? "," : "") << lock.waiters[i].client;
        lines.push_back(s.str());
    }
    const WaitForGraph graph = buildGraphLocked();
    for (const WaitEdge& e : graph.edges()) {
        lines.push_back("edge from=" + std::to_string(e.from) + " to=" + std::to_string(e.to) +
                        " resource=" + e.resource);
    }
    const std::vector<WaitEdge> cycle = graph.findCycle();
    lines.push_back(cycle.empty() ? "cycle none" : "cycle detected path=" + describeCycle(cycle, true));
    if (lastDeadlock_) {
        const auto age = std::chrono::duration_cast<std::chrono::milliseconds>(
                             Clock::now() - lastDeadlock_->at)
                             .count();
        lines.push_back("last_deadlock age_ms=" + std::to_string(age) + " victim=" +
                        lastDeadlock_->victim + " resource=" + lastDeadlock_->resource +
                        " path=" + lastDeadlock_->path);
    } else {
        lines.push_back("last_deadlock none");
    }
    {
        static const char* const kModes[] = {"off", "warn", "prevent"};
        std::ostringstream s;
        s << "prediction mode=" << kModes[static_cast<int>(options_.prediction)]
          << " order_edges=" << orderEdges_ << " potential_deadlocks=" << stats_.potentialDeadlocks
          << " refused=" << stats_.orderViolationsRefused;
        lines.push_back(s.str());
    }
    if (lastPrediction_) {
        const auto age = std::chrono::duration_cast<std::chrono::milliseconds>(
                             Clock::now() - lastPrediction_->at)
                             .count();
        lines.push_back("last_prediction age_ms=" + std::to_string(age) + " client=" +
                        lastPrediction_->client + " order=" + lastPrediction_->order +
                        " conflicts=" + lastPrediction_->conflict +
                        " action=" + (lastPrediction_->refused ? "refused" : "warned"));
    } else {
        lines.push_back("last_prediction none");
    }
    return lines;
}

bool LockManager::checkInvariantsLocked(std::string* problem) const {
    auto fail = [&](const std::string& why) {
        if (problem) *problem = why;
        return false;
    };
    for (const auto& [resource, lock] : locks_) {
        if (lock.owner == kNoClient) return fail("lock " + resource + " is in the table without an owner");
        const auto owner = clients_.find(lock.owner);
        if (owner == clients_.end()) return fail("lock " + resource + " owned by unknown client");
        if (!owner->second.held.count(resource))
            return fail("owner of " + resource + " does not list it as held");
        std::set<ClientId> seen;
        for (const Waiter& w : lock.waiters) {
            if (w.client == lock.owner) return fail("owner waits for its own lock " + resource);
            if (!seen.insert(w.client).second) return fail("duplicate waiter on " + resource);
            const auto wc = clients_.find(w.client);
            if (wc == clients_.end()) return fail("stale waiter on " + resource);
            const auto& p = wc->second.pending;
            if (!p || p->resource != resource || p->seq != w.seq)
                return fail("queue entry on " + resource + " does not match the client's pending request");
        }
    }
    std::size_t recovered = 0;
    for (const auto& [id, c] : clients_) {
        if (c.recovered) {
            ++recovered;
            if (c.pending) return fail("recovered session " + std::to_string(id) + " is waiting");
        }
        for (const std::string& resource : c.held) {
            const auto it = locks_.find(resource);
            if (it == locks_.end() || it->second.owner != id)
                return fail("client " + std::to_string(id) + " thinks it holds " + resource);
        }
        if (c.pending) {
            const auto it = locks_.find(c.pending->resource);
            if (it == locks_.end()) return fail("client waits for a lock nobody holds");
            const auto n = std::count_if(it->second.waiters.begin(), it->second.waiters.end(),
                                         [&](const Waiter& w) { return w.client == id; });
            if (n != 1) return fail("pending request not queued exactly once");
        }
    }
    if (recovered != recoveredLeft_) return fail("recovered-session count is out of date");
    if (options_.deadlockDetection && !buildGraphLocked().findCycle().empty())
        return fail("a deadlock cycle survived recovery");
    return true;
}

void LockManager::verifyLocked(const char* operation) {
    if (!options_.checkInvariants) return;
    std::string problem;
    if (!checkInvariantsLocked(&problem)) {
        stats_.invariantViolations++;
        LOG_ERROR("INVARIANT VIOLATION after " << operation << ": " << problem);
    }
}

std::string LockManager::label(ClientId id) const {
    const auto it = clients_.find(id);
    if (it == clients_.end() || it->second.name.empty()) return std::to_string(id);
    return std::to_string(id) + "(" + it->second.name + ")";
}

// compact:  1(A)-[Y]->2(B)-[X]->1(A)        (one token, used in the protocol)
// verbose:  1(A) --waits for Y--> 2(B) --waits for X--> 1(A)
std::string LockManager::describeCycle(const std::vector<WaitEdge>& cycle, bool compact) const {
    std::string out = label(cycle.front().from);
    for (const WaitEdge& e : cycle) {
        out += compact ? "-[" + e.resource + "]->" : " --waits for " + e.resource + "--> ";
        out += label(e.to);
    }
    return out;
}

std::string LockManager::describeGraph(const WaitForGraph& graph) const {
    if (graph.empty()) return "(no edges)";
    std::string out;
    for (const WaitEdge& e : graph.edges()) {
        if (!out.empty()) out += "; ";
        out += label(e.from) + " -> " + label(e.to) + " [" + e.resource + "]";
    }
    return out;
}

}  // namespace dlm

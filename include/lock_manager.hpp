#pragma once
// The lock table: exclusive named locks, FIFO wait queues, ownership checks,
// deadlock detection/recovery and disconnect cleanup.
//
// The LockManager knows nothing about sockets. It talks to clients only
// through a MessageSink, which the Server implements by appending the
// message to that client's outgoing queue.
//
// Synchronisation: ONE mutex (mu_) protects the whole lock table. Every
// public method takes it for its full duration, so each operation (including
// "release + hand off to next waiter" and "detect cycle + abort victim") is
// atomic with respect to every other client thread. Replies are queued via
// the sink while mu_ is still held, which guarantees that every client sees
// its messages in exactly the order the state changes happened.
//
// Crash recovery (optional, see journal.hpp): every session has a random
// session token. With a Journal attached, each grant and release is
// journaled before anyone is told about it. After a restart the recovered
// locks belong to "recovered" sessions that have no connection yet; the old
// client reclaims them with RESUME <token>, and whatever is not reclaimed
// within the grace period is released to the waiters.

#include <chrono>
#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "journal.hpp"
#include "types.hpp"
#include "wait_for_graph.hpp"

namespace dlm {

class MessageSink {
public:
    virtual ~MessageSink() = default;
    // Queue `message` (possibly multi-line) for client `id`.
    // Called with the LockManager mutex held: must be fast, must never block
    // on the network and must never call back into the LockManager.
    virtual void deliver(ClientId id, const std::string& message) = 0;
};

// Deadlock prediction by lock-order learning (see docs/DEADLOCK_PREDICTION.md).
//   Off     : no prediction (detection + recovery only)
//   Warn    : learn lock orders; warn when a request contradicts a learned order
//   Prevent : additionally refuse such a request (the learned order becomes a rule)
enum class PredictionMode { Off, Warn, Prevent };

struct LockManagerOptions {
    bool deadlockDetection = true;  // run detection + recovery automatically
    bool checkInvariants = false;   // verify the lock table after every change
    PredictionMode prediction = PredictionMode::Warn;
    // Hold timeout (lease): a lock held longer than this is released
    // automatically and its owner gets EVENT EXPIRED. 0 = off. Models the
    // payment window of a booking system: an agent that walks away (or
    // hangs) cannot keep seats forever.
    long long holdTimeoutMs = 0;
};

struct LockManagerStats {
    std::uint64_t immediateGrants = 0;    // LOCK/TRYLOCK granted at once
    std::uint64_t queuedRequests = 0;     // LOCK requests that had to wait
    std::uint64_t handoffGrants = 0;      // waiters granted on release
    std::uint64_t releases = 0;
    std::uint64_t deadlocksDetected = 0;
    std::uint64_t requestsAborted = 0;    // deadlock victims
    std::uint64_t requestsCancelled = 0;  // CANCEL by the client
    std::uint64_t disconnectCleanups = 0;
    std::uint64_t locksFreedByCleanup = 0;
    std::uint64_t invariantViolations = 0;
    std::uint64_t sessionsRecovered = 0;  // restored from the journal at startup
    std::uint64_t sessionsResumed = 0;    // reclaimed with RESUME
    std::uint64_t sessionsExpired = 0;    // not reclaimed within the grace period
    std::uint64_t potentialDeadlocks = 0;  // lock-order conflicts predicted (Warn mode)
    std::uint64_t orderViolationsRefused = 0;  // requests refused (Prevent mode)
    std::uint64_t holdsExpired = 0;            // locks released by the hold timeout
};

enum class LockOutcome {
    Granted,  // caller owns the lock now
    Queued,   // caller is waiting; EVENT GRANTED or EVENT ABORTED follows
    Aborted,  // caller was queued and immediately chosen as deadlock victim
    Busy,     // TRYLOCK only: lock held by someone else
    Refused,  // Prevent mode: the request contradicts a learned lock order
    Error     // ALREADY_OWNER / ALREADY_WAITING / unknown client
};

class LockManager {
public:
    // `journal` (optional, must outlive the manager) makes ownership durable.
    explicit LockManager(MessageSink& sink, LockManagerOptions options = {},
                         Journal* journal = nullptr);

    // ---- client lifecycle ---------------------------------------------
    // Returns the new session's token (sent to the client in EVENT WELCOME).
    std::string registerClient(ClientId id);
    // Removes the client's pending request, releases all its locks (handing
    // them to waiters) and forgets the client. Idempotent: returns false if
    // the client was already cleaned up.
    bool disconnectClient(ClientId id);

    // ---- crash recovery -------------------------------------------------
    // Called once at startup, before any client connects: re-creates the
    // locks of the previous incarnation, owned by recovered sessions with
    // ids from `firstId` upwards. Returns the next free id.
    ClientId restore(const RecoveredState& state, ClientId firstId,
                     std::chrono::milliseconds gracePeriod);
    // Releases the locks of recovered sessions whose grace period is over
    // (all of them if `all`). Returns how many sessions expired.
    std::size_t expireRecovered(bool all = false);
    // Milliseconds until the grace period ends; -1 if no recovered session
    // is waiting to be reclaimed.
    long long recoveryRemainingMs() const;

    // ---- hold timeout (lease) -------------------------------------------
    // Releases every lock held longer than holdTimeoutMs (hand-off to the
    // next waiter as usual). Returns how many were released.
    std::size_t expireHolds();
    // Milliseconds until the next lock reaches its hold timeout; -1 if the
    // timeout is off or no lock is held.
    long long nextHoldExpiryMs() const;

    // ---- commands (each sends exactly one reply to `id`) -------------
    // RESUME <token>: take over the locks of a recovered session.
    bool resume(ClientId id, const std::string& token);
    LockOutcome lock(ClientId id, const std::string& resource);
    LockOutcome tryLock(ClientId id, const std::string& resource);
    bool unlock(ClientId id, const std::string& resource);
    std::size_t unlockAll(ClientId id);
    bool cancel(ClientId id, const std::string& resource);  // "" = any
    void setName(ClientId id, const std::string& name);
    void sendStatus(ClientId id);

    // ---- thread-safe introspection (tests, STATUS) ---------------------
    ClientId ownerOf(const std::string& resource) const;
    std::vector<ClientId> waitersOf(const std::string& resource) const;
    WaitForGraph buildWaitForGraph() const;
    LockManagerStats stats() const;
    std::vector<std::string> statusLines() const;
    bool checkInvariants(std::string* problem = nullptr) const;

private:
    using Clock = std::chrono::steady_clock;

    struct PendingRequest {
        std::string resource;
        std::uint64_t seq;        // global request number; larger = younger
        Clock::time_point since;  // when the client started waiting
    };
    struct ClientInfo {
        ClientId id = kNoClient;
        std::string name;
        std::string token;       // session token: identity across a crash
        bool recovered = false;  // restored from the journal, not connected
        std::set<std::string> held;             // locks this client owns
        std::optional<PendingRequest> pending;  // at most one blocked LOCK
    };
    struct Waiter {
        ClientId client;
        std::uint64_t seq;
    };
    struct LockState {
        ClientId owner = kNoClient;
        Clock::time_point acquiredAt;
        std::deque<Waiter> waiters;  // FIFO queue of blocked LOCK requests
    };
    using LockMap = std::map<std::string, LockState>;

    // Every *Locked() helper requires mu_ to be held by the caller.
    ClientInfo* findClientLocked(ClientId id);
    void grantLocked(const std::string& resource, LockState& lock, ClientInfo& client);
    void releaseLocked(LockMap::iterator it);
    void removePendingLocked(ClientInfo& client);
    WaitForGraph buildGraphLocked() const;
    void detectAndRecoverLocked();
    bool checkInvariantsLocked(std::string* problem) const;
    void verifyLocked(const char* operation);
    bool checkLockOrderLocked(ClientInfo& client, const std::string& resource);
    bool orderPathLocked(const std::string& from, const std::string& to,
                         std::vector<std::string>& path) const;
    std::vector<std::string> statusLinesLocked() const;
    std::string label(ClientId id) const;
    std::string newTokenLocked();
    void cleanupClientLocked(std::map<ClientId, ClientInfo>::iterator cit);
    std::string describeCycle(const std::vector<WaitEdge>& cycle, bool compact) const;
    std::string describeGraph(const WaitForGraph& graph) const;
    void reply(ClientId id, const std::string& message) { sink_.deliver(id, message); }

    MessageSink& sink_;
    const LockManagerOptions options_;
    const Clock::time_point startedAt_;
    Journal* const journal_;  // nullptr = no persistence

    mutable std::mutex mu_;  // protects everything below
    LockMap locks_;          // only locks that are currently owned
    std::map<ClientId, ClientInfo> clients_;
    std::uint64_t nextSeq_ = 1;
    LockManagerStats stats_;
    std::uint64_t tokenState_;              // session-token generator state
    Clock::time_point recoveryDeadline_{};  // end of the grace period
    std::size_t recoveredLeft_ = 0;         // recovered sessions not yet resumed

    // Most recent deadlock (reported by STATUS, used by the dashboard; a
    // deadlock is resolved within microseconds, too fast to see by polling).
    struct LastDeadlock {
        std::string path;       // compact cycle, e.g. 1(A)-[Y]->2(B)-[X]->1(A)
        std::string victim;     // label of the victim at that moment
        std::string resource;   // the aborted request's lock
        Clock::time_point at;
    };
    std::optional<LastDeadlock> lastDeadlock_;

    // Lock-order graph learned at run time: order_[X][Y] = label of the first
    // client that requested Y while holding X (an edge X -> Y).
    std::map<std::string, std::map<std::string, std::string>> order_;
    std::size_t orderEdges_ = 0;
    std::set<std::pair<std::string, std::string>> warned_;  // each conflict is reported once
    struct LastPrediction {
        std::string order;     // the new order, e.g. Y->X
        std::string conflict;  // the learned opposite path, e.g. X->Y
        std::string client;
        bool refused;
        Clock::time_point at;
    };
    std::optional<LastPrediction> lastPrediction_;
};

}  // namespace dlm

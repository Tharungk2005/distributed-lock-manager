// Unit tests for the wait-for graph and the LockManager, without any network.
// The LockManager is driven directly and its replies are captured by a
// RecordingSink. Build and run:  make unit   (or ./bin/unit_tests)

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <iostream>
#include <map>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "journal.hpp"
#include "lock_manager.hpp"
#include "logger.hpp"
#include "protocol.hpp"
#include "wait_for_graph.hpp"

using namespace dlm;

namespace {

int g_checks = 0;
int g_failures = 0;

#define CHECK(cond)                                                                  \
    do {                                                                             \
        ++g_checks;                                                                  \
        if (!(cond)) {                                                               \
            ++g_failures;                                                            \
            std::cerr << "  CHECK FAILED " << __FILE__ << ":" << __LINE__ << ": " #cond \
                      << "\n";                                                       \
        }                                                                            \
    } while (0)

class RecordingSink : public MessageSink {
public:
    void deliver(ClientId id, const std::string& message) override {
        std::lock_guard<std::mutex> g(mu_);
        messages_[id].push_back(message);
    }
    std::string last(ClientId id) {
        std::lock_guard<std::mutex> g(mu_);
        auto& v = messages_[id];
        return v.empty() ? "" : v.back();
    }
    bool received(ClientId id, const std::string& prefix) {
        std::lock_guard<std::mutex> g(mu_);
        for (const auto& m : messages_[id])
            if (m.compare(0, prefix.size(), prefix) == 0) return true;
        return false;
    }
    void clear() {
        std::lock_guard<std::mutex> g(mu_);
        messages_.clear();
    }

private:
    std::mutex mu_;
    std::map<ClientId, std::vector<std::string>> messages_;
};

bool startsWith(const std::string& s, const std::string& p) { return s.compare(0, p.size(), p) == 0; }

// ------------------------------------------------------------------ graph
void testGraphAcyclic() {
    WaitForGraph g;
    CHECK(g.findCycle().empty());
    g.addEdge(1, 2, "X");
    g.addEdge(2, 3, "Y");
    g.addEdge(1, 3, "Z");
    CHECK(g.findCycle().empty());
    CHECK(g.nodeCount() == 3);
}

void testGraphTwoCycle() {
    WaitForGraph g;
    g.addEdge(1, 2, "Y");
    g.addEdge(2, 1, "X");
    const auto c = g.findCycle();
    CHECK(c.size() == 2);
    if (c.size() == 2) {
        CHECK(c[0].to == c[1].from);
        CHECK(c[1].to == c[0].from);
    }
}

void testGraphThreeCycleReachedFromOutside() {
    // 5 -> 1 -> 2 -> 3 -> 1 : node 5 is not part of the cycle.
    WaitForGraph g;
    g.addEdge(5, 1, "P");
    g.addEdge(1, 2, "A");
    g.addEdge(2, 3, "B");
    g.addEdge(3, 1, "C");
    const auto c = g.findCycle();
    CHECK(c.size() == 3);
    for (const auto& e : c) CHECK(e.from != 5);
    for (std::size_t i = 0; i < c.size(); ++i) CHECK(c[i].to == c[(i + 1) % c.size()].from);
}

void testGraphSelfLoopAndComponents() {
    WaitForGraph g;
    g.addEdge(1, 2, "A");
    g.addEdge(7, 7, "S");
    const auto c = g.findCycle();
    CHECK(c.size() == 1 && c[0].from == 7 && c[0].to == 7);
}

void testGraphLongChain() {
    WaitForGraph g;
    for (ClientId i = 1; i < 2000; ++i) g.addEdge(i, i + 1, "R" + std::to_string(i));
    CHECK(g.findCycle().empty());
    g.addEdge(2000, 1, "back");
    CHECK(g.findCycle().size() == 2000);
}

// ------------------------------------------------------------------ lock manager
void testGrantQueueAndFifoHandoff() {
    RecordingSink sink;
    LockManager lm(sink, {true, true});
    for (ClientId c = 1; c <= 4; ++c) lm.registerClient(c);
    CHECK(lm.lock(1, "X") == LockOutcome::Granted);
    CHECK(sink.last(1) == "OK GRANTED X");
    CHECK(lm.lock(2, "X") == LockOutcome::Queued);
    CHECK(sink.last(2) == "OK QUEUED X owner=1 position=1");
    CHECK(lm.lock(3, "X") == LockOutcome::Queued);
    CHECK(lm.lock(4, "X") == LockOutcome::Queued);
    CHECK(lm.waitersOf("X") == (std::vector<ClientId>{2, 3, 4}));
    CHECK(lm.unlock(1, "X"));
    CHECK(lm.ownerOf("X") == 2);
    CHECK(startsWith(sink.last(2), "EVENT GRANTED X"));
    CHECK(!sink.received(3, "EVENT GRANTED"));
    CHECK(lm.unlock(2, "X"));
    CHECK(lm.ownerOf("X") == 3);
    CHECK(lm.unlock(3, "X"));
    CHECK(lm.ownerOf("X") == 4);
    CHECK(lm.unlock(4, "X"));
    CHECK(lm.ownerOf("X") == kNoClient);
    CHECK(lm.checkInvariants());
}

void testOwnershipRules() {
    RecordingSink sink;
    LockManager lm(sink, {true, true});
    lm.registerClient(1);
    lm.registerClient(2);
    CHECK(lm.lock(1, "X") == LockOutcome::Granted);
    CHECK(!lm.unlock(2, "X"));
    CHECK(sink.last(2) == "ERR NOT_OWNER X owner=1");
    CHECK(!lm.unlock(2, "Nope"));
    CHECK(sink.last(2) == "ERR NOT_HELD Nope");
    CHECK(lm.lock(1, "X") == LockOutcome::Error);  // non-re-entrant
    CHECK(sink.last(1) == "ERR ALREADY_OWNER X");
    CHECK(lm.tryLock(2, "X") == LockOutcome::Busy);
    CHECK(sink.last(2) == "ERR BUSY X owner=1");
    CHECK(lm.tryLock(2, "Y") == LockOutcome::Granted);
    CHECK(lm.lock(2, "X") == LockOutcome::Queued);
    CHECK(lm.lock(2, "Z") == LockOutcome::Error);  // one pending request at a time
    CHECK(sink.last(2) == "ERR ALREADY_WAITING X");
    CHECK(lm.ownerOf("X") == 1);
    CHECK(lm.cancel(2, ""));
    CHECK(sink.last(2) == "OK CANCELLED X");
    CHECK(lm.waitersOf("X").empty());
    CHECK(!lm.cancel(2, ""));
    CHECK(lm.unlockAll(1) == 1);
    CHECK(lm.unlockAll(2) == 1);
    CHECK(lm.checkInvariants());
}

void testTwoWayDeadlock() {
    RecordingSink sink;
    LockManager lm(sink, {true, true});
    lm.registerClient(1);  // A
    lm.registerClient(2);  // B
    CHECK(lm.lock(1, "X") == LockOutcome::Granted);
    CHECK(lm.lock(2, "Y") == LockOutcome::Granted);
    CHECK(lm.lock(1, "Y") == LockOutcome::Queued);
    CHECK(lm.lock(2, "X") == LockOutcome::Aborted);  // B's request is youngest -> victim
    CHECK(startsWith(sink.last(2), "EVENT ABORTED X reason=DEADLOCK cycle="));
    CHECK(lm.stats().deadlocksDetected == 1);
    CHECK(lm.stats().requestsAborted == 1);
    CHECK(lm.buildWaitForGraph().findCycle().empty());
    CHECK(lm.ownerOf("Y") == 2);  // the victim keeps the locks it holds
    CHECK(lm.waitersOf("X").empty());
    CHECK(lm.waitersOf("Y") == std::vector<ClientId>{1});
    CHECK(lm.unlock(2, "Y"));  // victim backs off -> A makes progress
    CHECK(lm.ownerOf("Y") == 1);
    CHECK(startsWith(sink.last(1), "EVENT GRANTED Y"));
    CHECK(lm.checkInvariants());
}

void testThreeWayDeadlock() {
    RecordingSink sink;
    LockManager lm(sink, {true, true});
    for (ClientId c = 1; c <= 3; ++c) lm.registerClient(c);
    lm.lock(1, "X");
    lm.lock(2, "Y");
    lm.lock(3, "Z");
    CHECK(lm.lock(1, "Y") == LockOutcome::Queued);
    CHECK(lm.lock(2, "Z") == LockOutcome::Queued);
    CHECK(lm.lock(3, "X") == LockOutcome::Aborted);
    CHECK(lm.stats().deadlocksDetected == 1);
    CHECK(lm.buildWaitForGraph().edges().size() == 2);
    CHECK(lm.buildWaitForGraph().findCycle().empty());
    CHECK(lm.checkInvariants());
}

void testDetectionDisabled() {
    RecordingSink sink;
    LockManager lm(sink, {false, true});
    lm.registerClient(1);
    lm.registerClient(2);
    lm.lock(1, "X");
    lm.lock(2, "Y");
    lm.lock(1, "Y");
    CHECK(lm.lock(2, "X") == LockOutcome::Queued);  // nobody resolves it
    CHECK(lm.buildWaitForGraph().findCycle().size() == 2);
    CHECK(lm.stats().deadlocksDetected == 0);
    // Disconnecting a participant breaks the deadlock.
    CHECK(lm.disconnectClient(2));
    CHECK(lm.ownerOf("Y") == 1);
    CHECK(lm.buildWaitForGraph().findCycle().empty());
}

void testDisconnectCleanup() {
    RecordingSink sink;
    LockManager lm(sink, {true, true});
    for (ClientId c = 1; c <= 3; ++c) lm.registerClient(c);
    lm.lock(1, "X");
    lm.lock(1, "Q");
    lm.lock(2, "X");
    lm.lock(3, "X");
    // A waiter disconnects: its queue entry disappears.
    CHECK(lm.disconnectClient(2));
    CHECK(lm.waitersOf("X") == std::vector<ClientId>{3});
    // The holder disconnects: X goes to the next waiter, Q becomes free.
    CHECK(lm.disconnectClient(1));
    CHECK(lm.ownerOf("X") == 3);
    CHECK(lm.ownerOf("Q") == kNoClient);
    CHECK(startsWith(sink.last(3), "EVENT GRANTED X"));
    CHECK(!sink.received(2, "EVENT GRANTED"));  // never granted to a dead client
    CHECK(!lm.disconnectClient(1));             // idempotent
    CHECK(lm.stats().disconnectCleanups == 2);
    CHECK(lm.checkInvariants());
}

// Random operations from many clients; invariants are checked after every
// step and no deadlock cycle may survive.
void testRandomizedInvariants() {
    RecordingSink sink;
    LockManager lm(sink, {true, false});
    std::mt19937 rng(12345);
    std::vector<ClientId> live;
    ClientId nextId = 1;
    const std::vector<std::string> names = {"A", "B", "C", "D", "E"};
    bool ok = true;
    for (int step = 0; step < 20000 && ok; ++step) {
        if (live.size() < 3 || rng() % 50 == 0) {
            lm.registerClient(nextId);
            live.push_back(nextId++);
        }
        const ClientId c = live[rng() % live.size()];
        const std::string& r = names[rng() % names.size()];
        switch (rng() % 8) {
            case 0: case 1: case 2: lm.lock(c, r); break;
            case 3: lm.tryLock(c, r); break;
            case 4: case 5: lm.unlock(c, r); break;
            case 6: lm.cancel(c, ""); break;
            case 7:
                if (rng() % 4 == 0) {
                    lm.disconnectClient(c);
                    live.erase(std::find(live.begin(), live.end(), c));
                } else {
                    lm.unlockAll(c);
                }
                break;
        }
        std::string why;
        if (!lm.checkInvariants(&why)) {
            std::cerr << "  step " << step << ": " << why << "\n";
            ok = false;
        }
        if (!lm.buildWaitForGraph().findCycle().empty()) ok = false;
    }
    CHECK(ok);
    CHECK(lm.stats().deadlocksDetected > 0);  // the workload really did deadlock
    std::cout << "    random workload: " << lm.stats().deadlocksDetected
              << " deadlocks detected and resolved\n";
}

// Many threads use TRYLOCK/UNLOCK concurrently; at most one thread may be
// "inside" each resource at any time.
void testConcurrentMutualExclusion() {
    RecordingSink sink;
    LockManager lm(sink, {true, false});
    constexpr int kThreads = 8;
    for (ClientId c = 1; c <= kThreads; ++c) lm.registerClient(c);
    std::atomic<int> inside[3] = {{0}, {0}, {0}};
    std::atomic<bool> violation{false};
    std::atomic<long> grants{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(t);
            for (int i = 0; i < 20000; ++i) {
                const int r = rng() % 3;
                const std::string name = "R" + std::to_string(r);
                if (lm.tryLock(t + 1, name) == LockOutcome::Granted) {
                    if (inside[r].fetch_add(1) != 0) violation = true;
                    grants++;
                    inside[r].fetch_sub(1);
                    lm.unlock(t + 1, name);
                }
            }
        });
    }
    for (auto& th : threads) th.join();
    CHECK(!violation.load());
    CHECK(grants.load() > 0);
    CHECK(lm.checkInvariants());
}

void testProtocolParser() {
    using protocol::parseCommand;
    using K = protocol::ParseResult::Kind;
    CHECK(parseCommand("LOCK X").kind == K::Ok);
    CHECK(parseCommand("lock   db.table:row-1").kind == K::Ok);
    CHECK(parseCommand("").kind == K::Empty);
    CHECK(parseCommand("   ").kind == K::Empty);
    CHECK(startsWith(parseCommand("LOCK").error, "ERR BAD_ARGS"));
    CHECK(startsWith(parseCommand("LOCK a b").error, "ERR BAD_ARGS"));
    CHECK(startsWith(parseCommand("LOCK a/b").error, "ERR BAD_NAME"));
    CHECK(startsWith(parseCommand("LOCK " + std::string(65, 'a')).error, "ERR BAD_NAME"));
    CHECK(parseCommand("LOCK " + std::string(64, 'a')).kind == K::Ok);
    CHECK(startsWith(parseCommand("FROB X").error, "ERR UNKNOWN_COMMAND"));
    CHECK(startsWith(parseCommand(std::string("LOCK \x01X")).error, "ERR BAD_REQUEST"));
    CHECK(parseCommand("CANCEL").kind == K::Ok);
    CHECK(parseCommand("CANCEL X").kind == K::Ok);
}

// ------------------------------------------------------------------ crash recovery
std::string makeTempDir() {
    char pattern[] = "/tmp/dlm_unit_XXXXXX";
    const char* dir = ::mkdtemp(pattern);
    return dir ? std::string(dir) + "/state" : std::string("/tmp/dlm_unit_state");
}

std::size_t countLines(const std::string& path) {
    std::ifstream in(path);
    std::size_t n = 0;
    for (std::string l; std::getline(in, l);) ++n;
    return n;
}

void testJournalEncoding() {
    CHECK(Journal::crc32("123456789") == 0xCBF43926u);  // standard CRC-32 check value
    std::string body;
    const std::string line = Journal::encode("G X 0123abcd");
    CHECK(Journal::decode(line, body) && body == "G X 0123abcd");
    CHECK(!Journal::decode("G X 0123abcd", body));                 // no checksum
    CHECK(!Journal::decode(line.substr(0, line.size() - 1), body));  // torn
    std::string flipped = line;
    flipped[2] = 'Y';  // a different resource with the old checksum
    CHECK(!Journal::decode(flipped, body));
}

void testJournalReplayAndTornTail() {
    const std::string dir = makeTempDir();
    {
        Journal j;
        RecoveredState st;
        std::string err;
        CHECK(j.open(dir, false, st, err));
        CHECK(!st.journalFound && st.epoch == 1 && st.owners.empty());
        j.recordGrant("X", "aaaa");
        j.recordGrant("Y", "bbbb");
        j.recordName("bbbb", "B");
        j.recordRelease("X");
        j.recordGrant("Z", "aaaa");
        // A second server on the same directory is refused.
        Journal other;
        RecoveredState st2;
        CHECK(!other.open(dir, false, st2, err));
        CHECK(err.find("already used") != std::string::npos);
    }  // "crash": the process forgets everything that is not on disk
    {
        std::ofstream out(dir + "/dlm.journal", std::ios::app);
        out << Journal::encode("R Y") << "\n";
        out << "G W cccc *1234";  // torn last line, no newline
    }
    Journal j;
    RecoveredState st;
    std::string err;
    CHECK(j.open(dir, false, st, err));
    CHECK(st.journalFound && st.epoch == 2);
    CHECK(st.recordsDiscarded == 1);
    CHECK(st.owners.size() == 1 && st.owners.at("Z") == "aaaa");  // X released, Y released, W torn
    CHECK(st.names.empty());  // B owns nothing any more
    // The startup snapshot is compact: header + one record per owned lock.
    CHECK(countLines(j.path()) == 2);
}

void testJournalCompaction() {
    const std::string dir = makeTempDir();
    Journal j;
    RecoveredState st;
    std::string err;
    CHECK(j.open(dir, true, st, err));  // with fdatasync
    j.setCompactEvery(10);
    for (int i = 0; i < 95; ++i) {
        j.recordGrant("L" + std::to_string(i % 3), "tok");
        j.recordRelease("L" + std::to_string(i % 3));
    }
    j.recordGrant("keep", "tok");
    CHECK(j.compactions() >= 19);
    CHECK(countLines(j.path()) <= 11);  // never the whole 191-record history
    CHECK(j.writeErrors() == 0);
}

void testLockManagerCrashRecovery() {
    const std::string dir = makeTempDir();
    std::string tokenA, tokenB;
    {
        RecordingSink sink;
        Journal journal;
        RecoveredState st;
        std::string err;
        CHECK(journal.open(dir, false, st, err));
        LockManager lm(sink, LockManagerOptions{true, true}, &journal);
        tokenA = lm.registerClient(1);
        tokenB = lm.registerClient(2);
        CHECK(tokenA.size() == 16 && tokenA != tokenB);
        lm.setName(1, "A");
        lm.lock(1, "X");
        lm.lock(1, "Y");
        lm.lock(2, "Z");
        CHECK(lm.lock(2, "X") == LockOutcome::Queued);  // waiters are not persisted
        // Crash: the manager and journal vanish without any cleanup.
    }
    RecordingSink sink;
    Journal journal;
    RecoveredState st;
    std::string err;
    CHECK(journal.open(dir, false, st, err));
    CHECK(st.epoch == 2 && st.owners.size() == 3);
    LockManager lm(sink, LockManagerOptions{true, true}, &journal);
    const ClientId next = lm.restore(st, 1, std::chrono::milliseconds(60000));
    CHECK(next == 3);  // two recovered sessions got ids 1 and 2
    CHECK(lm.recoveryRemainingMs() > 0);
    CHECK(lm.ownerOf("X") != kNoClient && lm.ownerOf("Z") != kNoClient);
    CHECK(lm.waitersOf("X").empty());

    lm.registerClient(3);
    lm.registerClient(4);
    lm.registerClient(5);
    CHECK(lm.tryLock(4, "X") == LockOutcome::Busy);   // reserved for A
    CHECK(lm.lock(4, "Z") == LockOutcome::Queued);    // waits for B's recovered session
    lm.lock(5, "W");
    CHECK(!lm.resume(5, tokenA));                      // already holds W
    CHECK(startsWith(sink.last(5), "ERR RESUME_NOT_ALLOWED"));
    CHECK(!lm.resume(3, "ffffffffffffffff"));
    CHECK(startsWith(sink.last(3), "ERR UNKNOWN_SESSION"));
    CHECK(lm.resume(3, tokenA));
    CHECK(sink.last(3) == "OK RESUMED session=" + tokenA + " count=2 locks=X,Y");
    CHECK(lm.ownerOf("X") == 3 && lm.ownerOf("Y") == 3);
    lm.registerClient(6);
    CHECK(!lm.resume(6, tokenA));                      // a token can be resumed only once
    CHECK(startsWith(sink.last(6), "ERR UNKNOWN_SESSION"));
    CHECK(lm.unlock(3, "X"));
    CHECK(lm.recoveryRemainingMs() > 0);               // B is still outstanding
    CHECK(lm.expireRecovered() == 0);                  // grace period not over yet
    CHECK(lm.expireRecovered(true) == 1);              // force the end of the grace period
    CHECK(lm.ownerOf("Z") == 4 && sink.received(4, "EVENT GRANTED Z"));
    CHECK(lm.recoveryRemainingMs() == -1);
    const LockManagerStats s = lm.stats();
    CHECK(s.sessionsRecovered == 2 && s.sessionsResumed == 1 && s.sessionsExpired == 1);
    CHECK(s.invariantViolations == 0);
    std::string problem;
    CHECK(lm.checkInvariants(&problem));
}

void testResumeWithoutPersistence() {
    RecordingSink sink;
    LockManager lm(sink);
    lm.registerClient(1);
    CHECK(!lm.resume(1, "0123456789abcdef"));
    CHECK(startsWith(sink.last(1), "ERR PERSISTENCE_OFF"));
    CHECK(lm.recoveryRemainingMs() == -1);
    using K = protocol::ParseResult::Kind;
    CHECK(protocol::parseCommand("RESUME 0123456789abcdef").kind == K::Ok);
    CHECK(startsWith(protocol::parseCommand("RESUME").error, "ERR BAD_ARGS"));
}

// ------------------------------------------------------------------ deadlock prediction
void testPredictionWarnsBeforeDeadlock() {
    RecordingSink sink;
    LockManager lm(sink, LockManagerOptions{true, true, PredictionMode::Warn});
    lm.registerClient(1);
    lm.registerClient(2);
    lm.lock(1, "X");
    lm.lock(1, "Y");  // learns X -> Y
    lm.unlockAll(1);
    lm.lock(2, "Y");
    CHECK(lm.lock(2, "X") == LockOutcome::Granted);  // Y -> X: no deadlock now, but a risk
    CHECK(sink.received(2, "EVENT WARNING POTENTIAL_DEADLOCK order=Y->X conflicts=X->Y"));
    LockManagerStats s = lm.stats();
    CHECK(s.potentialDeadlocks == 1 && s.deadlocksDetected == 0);
    lm.unlockAll(2);
    lm.lock(2, "Y");
    lm.lock(2, "X");  // the same conflict is reported only once
    CHECK(lm.stats().potentialDeadlocks == 1);
    std::string problem;
    CHECK(lm.checkInvariants(&problem));
}

void testPredictionFindsLongerCycles() {
    RecordingSink sink;
    LockManager lm(sink, LockManagerOptions{true, true, PredictionMode::Warn});
    for (ClientId c = 1; c <= 3; ++c) lm.registerClient(c);
    lm.lock(1, "X"); lm.lock(1, "Y"); lm.unlockAll(1);  // X -> Y
    lm.lock(2, "Y"); lm.lock(2, "Z"); lm.unlockAll(2);  // Y -> Z
    CHECK(lm.stats().potentialDeadlocks == 0);
    lm.lock(3, "Z");
    lm.lock(3, "X");  // Z -> X closes X -> Y -> Z -> X: a 3-client deadlock is possible
    CHECK(sink.received(3, "EVENT WARNING POTENTIAL_DEADLOCK order=Z->X conflicts=X->Y->Z"));
    CHECK(lm.stats().potentialDeadlocks == 1);
}

void testPredictionPreventsTheDeadlock() {
    RecordingSink sink;
    LockManager lm(sink, LockManagerOptions{true, true, PredictionMode::Prevent});
    lm.registerClient(1);
    lm.registerClient(2);
    lm.lock(1, "X");
    lm.lock(2, "Y");
    CHECK(lm.lock(1, "Y") == LockOutcome::Queued);   // learns X -> Y
    CHECK(lm.lock(2, "X") == LockOutcome::Refused);  // Y -> X would close the cycle
    CHECK(startsWith(sink.last(2), "ERR ORDER_VIOLATION X order=Y->X conflicts=X->Y"));
    CHECK(lm.waitersOf("X").empty());
    LockManagerStats s = lm.stats();
    CHECK(s.orderViolationsRefused == 1 && s.deadlocksDetected == 0 && s.requestsAborted == 0);
    lm.unlockAll(2);  // the refused client follows the hint
    CHECK(lm.ownerOf("Y") == 1);
    std::string problem;
    CHECK(lm.checkInvariants(&problem));
}

void testPredictionOffAndTryLock() {
    RecordingSink sink;
    LockManager off(sink, LockManagerOptions{true, true, PredictionMode::Off});
    off.registerClient(1);
    off.lock(1, "X"); off.lock(1, "Y"); off.unlockAll(1);
    off.lock(1, "Y"); off.lock(1, "X");
    CHECK(off.stats().potentialDeadlocks == 0 && !sink.received(1, "EVENT WARNING"));
    RecordingSink sink2;
    LockManager lm(sink2, LockManagerOptions{true, true, PredictionMode::Prevent});
    lm.registerClient(1);
    lm.lock(1, "X");
    CHECK(lm.tryLock(1, "Y") == LockOutcome::Granted);  // TRYLOCK never waits: not learned
    lm.unlockAll(1);
    lm.lock(1, "Y");
    CHECK(lm.lock(1, "X") == LockOutcome::Granted);  // so Y -> X is allowed
}

// ------------------------------------------------------------------ hold timeout (lease)
void testHoldTimeout() {
    RecordingSink sink;
    LockManagerOptions opt{true, true, PredictionMode::Warn};
    opt.holdTimeoutMs = 50;
    LockManager lm(sink, opt);
    lm.registerClient(1);
    lm.registerClient(2);
    lm.lock(1, "S1");
    CHECK(lm.lock(2, "S1") == LockOutcome::Queued);
    CHECK(lm.nextHoldExpiryMs() >= 0 && lm.nextHoldExpiryMs() <= 50);
    CHECK(lm.expireHolds() == 0);  // not yet
    std::this_thread::sleep_for(std::chrono::milliseconds(80));
    CHECK(lm.expireHolds() == 1);
    CHECK(sink.received(1, "EVENT EXPIRED S1 reason=HOLD_TIMEOUT"));
    CHECK(lm.ownerOf("S1") == 2 && sink.received(2, "EVENT GRANTED S1"));
    CHECK(!lm.unlock(1, "S1"));  // the old holder no longer owns it
    CHECK(lm.stats().holdsExpired == 1);
    RecordingSink sink2;
    LockManager off(sink2);  // default: no timeout
    off.registerClient(1);
    off.lock(1, "S1");
    CHECK(off.nextHoldExpiryMs() == -1 && off.expireHolds() == 0);
    std::string problem;
    CHECK(lm.checkInvariants(&problem));
}

}  // namespace

int main() {
    Logger::setLevel(LogLevel::Error);  // keep test output readable
    struct Test {
        const char* name;
        void (*fn)();
    };
    const Test tests[] = {
        {"graph: acyclic graphs have no cycle", testGraphAcyclic},
        {"graph: 2-node cycle", testGraphTwoCycle},
        {"graph: 3-node cycle reached from a non-cycle node", testGraphThreeCycleReachedFromOutside},
        {"graph: self loop + separate components", testGraphSelfLoopAndComponents},
        {"graph: 2000-node chain, then closed into a cycle", testGraphLongChain},
        {"lock manager: grant, queue, FIFO hand-off", testGrantQueueAndFifoHandoff},
        {"lock manager: ownership, re-entrancy, TRYLOCK, CANCEL", testOwnershipRules},
        {"lock manager: 2-way deadlock detected and recovered", testTwoWayDeadlock},
        {"lock manager: 3-way deadlock detected and recovered", testThreeWayDeadlock},
        {"lock manager: detection disabled leaves the cycle", testDetectionDisabled},
        {"lock manager: disconnect cleanup of holder and waiter", testDisconnectCleanup},
        {"lock manager: 20000 random operations keep invariants", testRandomizedInvariants},
        {"lock manager: 8 threads, mutual exclusion holds", testConcurrentMutualExclusion},
        {"protocol: parser validation", testProtocolParser},
        {"journal: CRC-32 line encoding detects torn and corrupt lines", testJournalEncoding},
        {"journal: replay after a crash, torn tail ignored, directory lock", testJournalReplayAndTornTail},
        {"journal: periodic compaction keeps the file small (with fdatasync)", testJournalCompaction},
        {"recovery: restore, reserved locks, RESUME, grace-period expiry", testLockManagerCrashRecovery},
        {"recovery: RESUME without --state-dir is rejected", testResumeWithoutPersistence},
        {"prediction: opposite lock orders warned before any deadlock", testPredictionWarnsBeforeDeadlock},
        {"prediction: 3-lock order cycle X->Y->Z->X is predicted", testPredictionFindsLongerCycles},
        {"prediction: prevent mode refuses the cycle-closing request", testPredictionPreventsTheDeadlock},
        {"prediction: off mode and TRYLOCK learn nothing", testPredictionOffAndTryLock},
        {"hold timeout: a seat held too long goes to the next waiter", testHoldTimeout},
    };
    int failedTests = 0;
    for (const Test& t : tests) {
        const int before = g_failures;
        t.fn();
        const bool passed = g_failures == before;
        failedTests += passed ? 0 : 1;
        std::cout << (passed ? "[PASS] " : "[FAIL] ") << t.name << "\n";
    }
    std::cout << "\nunit tests: " << (std::size(tests) - failedTests) << "/" << std::size(tests)
              << " passed, " << g_checks << " checks, " << g_failures << " failed checks\n";
    return failedTests == 0 ? 0 : 1;
}

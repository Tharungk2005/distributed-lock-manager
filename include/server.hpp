#pragma once
// TCP front end of the lock manager.
//
// Threading model
//   * main thread       : accept loop (poll() on the listening socket and a
//                         self-pipe used to request shutdown)
//   * per client, reader: reads lines, parses commands, calls LockManager
//   * per client, writer: drains that client's outgoing message queue
//
// Crash recovery: with --state-dir the lock table is journaled to disk
// (journal.hpp). After a crash the restarted server replays the journal,
// reserves the recovered locks for their old sessions and gives the clients
// a grace period to send RESUME <session>. The accept loop's poll() timeout
// doubles as the timer that ends the grace period.
//
// A LOCK on a busy resource never blocks any thread: the request is put in
// the lock's wait queue and the client is told "OK QUEUED". When the lock is
// later released, whichever thread releases it queues "EVENT GRANTED" for the
// waiter. Network writes happen only in writer threads, outside every lock.
//
// Lock ordering (always acquired in this order, never the reverse):
//   LockManager::mu_  ->  Server::sessionsMu_  ->  Session::mu_
// Logger's mutex is a leaf lock.

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>

#include "journal.hpp"
#include "lock_manager.hpp"
#include "protocol.hpp"

namespace dlm {

struct ServerOptions {
    std::string bindAddress = "0.0.0.0";
    std::uint16_t port = 5050;
    bool deadlockDetection = true;
    bool checkInvariants = false;
    PredictionMode prediction = PredictionMode::Warn;
    long long holdTimeoutMs = 0;  // 0 = locks never expire
    std::size_t maxClients = 1000;
    std::string stateDir;            // "" = keep the lock table in memory only
    bool syncJournal = false;        // fdatasync() after every journal record
    long long recoveryGraceMs = 10000;
};

class Session;  // defined in server.cpp

class Server : public MessageSink {
public:
    explicit Server(const ServerOptions& options);
    ~Server() override;
    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    bool start(std::string& error);  // bind + listen
    std::uint16_t port() const { return port_; }
    void run();                      // accept loop; returns after requestStop()
    void requestStop();              // async-signal-safe

    // MessageSink: queue a message for a connected client.
    void deliver(ClientId id, const std::string& message) override;

private:
    void acceptClient();
    void clientThread(std::shared_ptr<Session> session);
    bool dispatch(Session& session, const protocol::Command& command);
    void finishSession(const std::shared_ptr<Session>& session);
    void shutdownAllSessions();

    ServerOptions options_;
    Journal journal_;  // declared before manager_, which points to it
    LockManager manager_;
    int listenFd_ = -1;
    int wakePipe_[2] = {-1, -1};
    std::uint16_t port_ = 0;
    std::atomic<bool> stopping_{false};
    std::atomic<ClientId> nextId_{1};

    std::mutex sessionsMu_;
    std::map<ClientId, std::shared_ptr<Session>> sessions_;

    std::mutex threadsMu_;
    std::condition_variable threadsCv_;
    std::size_t activeClientThreads_ = 0;
};

}  // namespace dlm

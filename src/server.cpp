#include "server.hpp"

#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <deque>
#include <thread>

#include "logger.hpp"
#include "net.hpp"

namespace dlm {

namespace reply = protocol::reply;

namespace {
constexpr std::size_t kMaxQueuedMessages = 10000;  // per client; beyond this it is "too slow"
constexpr int kSendTimeoutSeconds = 5;
}  // namespace

// ---------------------------------------------------------------------------
// Session: one connected client. Owns the socket and an outgoing message
// queue drained by a dedicated writer thread, so that no other thread ever
// blocks on this client's socket.
// ---------------------------------------------------------------------------
class Session {
public:
    Session(ClientId id, int fd, std::string peer) : id_(id), fd_(fd), peer_(std::move(peer)) {}
    ~Session() {
        if (fd_ >= 0) ::close(fd_);
    }

    ClientId id() const { return id_; }
    int fd() const { return fd_; }
    const std::string& peer() const { return peer_; }

    void startWriter() { writer_ = std::thread(&Session::writerLoop, this); }

    // Queue a message. Never blocks on the network (safe to call while the
    // LockManager mutex is held).
    void post(const std::string& message) {
        std::lock_guard<std::mutex> guard(mu_);
        if (closing_ || broken_) return;
        if (outbox_.size() >= kMaxQueuedMessages) {
            // The client is not reading its socket. Disconnect it instead of
            // letting it consume unbounded server memory.
            broken_ = true;
            ::shutdown(fd_, SHUT_RDWR);  // wakes the reader thread -> cleanup
            cv_.notify_all();
            LOG_WARN("Client " << id_ << " is not reading its messages; disconnecting it");
            return;
        }
        outbox_.push_back(message);
        cv_.notify_all();
    }

    // Flush what is queued, then stop the writer thread.
    void closeAndJoinWriter() {
        {
            std::lock_guard<std::mutex> guard(mu_);
            closing_ = true;
        }
        cv_.notify_all();
        if (writer_.joinable()) writer_.join();
    }

    void shutdownSocket(int how) { ::shutdown(fd_, how); }

    // Ensures cleanup runs once even if several error paths trigger it.
    bool markFinished() { return !finished_.exchange(true); }

private:
    void writerLoop() {
        std::unique_lock<std::mutex> lock(mu_);
        for (;;) {
            cv_.wait(lock, [&] { return !outbox_.empty() || closing_ || broken_; });
            if (broken_) return;
            if (outbox_.empty()) return;  // closing_ and everything flushed
            std::deque<std::string> batch;
            batch.swap(outbox_);
            lock.unlock();  // never hold a mutex during network I/O
            std::string data;
            for (const std::string& m : batch) {
                data += m;
                data += '\n';
            }
            const bool ok = net::sendAll(fd_, data.data(), data.size());
            const int err = errno;
            lock.lock();
            if (!ok) {
                broken_ = true;
                ::shutdown(fd_, SHUT_RDWR);  // make the reader notice too
                LOG_WARN("Send to client " << id_ << " failed: " << std::strerror(err));
                return;
            }
        }
    }

    const ClientId id_;
    const int fd_;
    const std::string peer_;
    std::thread writer_;
    std::atomic<bool> finished_{false};

    std::mutex mu_;  // protects outbox_, closing_, broken_
    std::condition_variable cv_;
    std::deque<std::string> outbox_;
    bool closing_ = false;
    bool broken_ = false;
};

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

Server::Server(const ServerOptions& options)
    : options_(options),
      manager_(*this, LockManagerOptions{options.deadlockDetection, options.checkInvariants, options.prediction,
                                  options.holdTimeoutMs},
               options.stateDir.empty() ? nullptr : &journal_) {}

Server::~Server() {
    if (listenFd_ >= 0) ::close(listenFd_);
    for (int fd : wakePipe_)
        if (fd >= 0) ::close(fd);
}

bool Server::start(std::string& error) {
    if (::pipe(wakePipe_) != 0) {
        error = std::string("pipe() failed: ") + std::strerror(errno);
        return false;
    }
    RecoveredState recovered;
    if (!options_.stateDir.empty() &&
        !journal_.open(options_.stateDir, options_.syncJournal, recovered, error)) {
        return false;
    }
    listenFd_ = net::listenOn(options_.bindAddress, options_.port, 128, error);
    if (listenFd_ < 0) return false;
    port_ = net::localPort(listenFd_);
    // Printed at every log level: scripts and tests wait for this line.
    Logger::log(LogLevel::Info,
                "Lock server listening on " + options_.bindAddress + ":" + std::to_string(port_) +
                    " | deadlock detection: " + (options_.deadlockDetection ? "ON" : "OFF") +
                    " | recovery policy: abort youngest request in cycle" +
                    " | hold timeout: " +
                    (options_.holdTimeoutMs > 0 ? std::to_string(options_.holdTimeoutMs) + " ms" : std::string("OFF")) +
                    " | prediction: " +
                    (options_.prediction == PredictionMode::Off    ? "OFF"
                     : options_.prediction == PredictionMode::Warn ? "WARN"
                                                                   : "PREVENT") +
                    " | persistence: " +
                    (options_.stateDir.empty() ? std::string("OFF")
                                               : journal_.path() + " epoch " +
                                                     std::to_string(journal_.epoch())));
    if (options_.stateDir.empty()) return true;

    if (!recovered.journalFound) {
        LOG_INFO("Crash recovery: no journal yet in " << options_.stateDir << " - fresh start");
    } else {
        LOG_INFO("Crash recovery: replayed " << recovered.recordsReplayed << " journal record(s)"
                 << (recovered.recordsDiscarded
                         ? ", discarded " + std::to_string(recovered.recordsDiscarded) +
                               " torn/corrupt record(s)"
                         : std::string())
                 << "; " << recovered.owners.size() << " lock(s) were held when the previous"
                 << " server (epoch " << recovered.epoch - 1 << ") stopped");
    }
    if (!recovered.owners.empty()) {
        nextId_ = manager_.restore(recovered, nextId_.load(),
                                   std::chrono::milliseconds(options_.recoveryGraceMs));
        LOG_INFO("Crash recovery: locks are reserved for " << options_.recoveryGraceMs
                 << " ms; clients reclaim them with RESUME <session>, the rest are then released");
    }
    return true;
}

void Server::requestStop() {
    // Only async-signal-safe operations: called from the SIGINT handler.
    stopping_.store(true);
    const char byte = 'x';
    const ssize_t ignored = ::write(wakePipe_[1], &byte, 1);
    (void)ignored;
}

void Server::run() {
    while (!stopping_.load()) {
        // While recovered locks are reserved, wake up when the grace period
        // ends; otherwise sleep until a connection or a shutdown request.
        const long long left = manager_.recoveryRemainingMs();
        const long long hold = manager_.nextHoldExpiryMs();  // hold timeout (lease)
        long long wait = left;
        if (hold >= 0 && (wait < 0 || hold < wait)) wait = hold;
        // A lock may be granted by another thread while we sleep here, so
        // with a hold timeout the loop must wake up regularly to check.
        if (options_.holdTimeoutMs > 0 && (wait < 0 || wait > 100)) wait = 100;
        const int timeout = wait < 0 ? -1 : static_cast<int>(std::min<long long>(wait + 1, 1000));
        pollfd fds[2] = {{listenFd_, POLLIN, 0}, {wakePipe_[0], POLLIN, 0}};
        const int n = ::poll(fds, 2, timeout);
        if (left >= 0 && manager_.recoveryRemainingMs() == 0) {
            const std::size_t expired = manager_.expireRecovered();
            if (expired > 0) {
                LOG_INFO("Crash recovery finished: " << expired
                         << " session(s) did not RESUME in time; their locks were released");
            }
        }
        if (options_.holdTimeoutMs > 0) manager_.expireHolds();
        if (n == 0) continue;
        if (n < 0) {
            if (errno == EINTR) continue;
            LOG_ERROR("poll() failed: " << std::strerror(errno));
            break;
        }
        if (fds[1].revents != 0) break;  // shutdown requested
        if (fds[0].revents & POLLIN) acceptClient();
    }
    shutdownAllSessions();
}

void Server::acceptClient() {
    const int fd = ::accept4(listenFd_, nullptr, nullptr, SOCK_CLOEXEC);
    if (fd < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == ECONNABORTED) return;
        LOG_WARN("accept() failed: " << std::strerror(errno));
        if (errno == EMFILE || errno == ENFILE)  // out of descriptors: back off
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        return;
    }
    net::configureConnectedSocket(fd, kSendTimeoutSeconds);
    const std::string peer = net::peerName(fd);

    {
        std::lock_guard<std::mutex> guard(sessionsMu_);
        if (sessions_.size() >= options_.maxClients) {
            net::sendLine(fd, reply::error("SERVER_FULL", "max_clients=" +
                                                              std::to_string(options_.maxClients)));
            ::close(fd);
            LOG_WARN("Rejected connection from " << peer << ": server full");
            return;
        }
    }

    const ClientId id = nextId_++;
    auto session = std::make_shared<Session>(id, fd, peer);
    const std::string token = manager_.registerClient(id);
    {
        std::lock_guard<std::mutex> guard(sessionsMu_);
        sessions_[id] = session;
    }
    LOG_INFO("Client " << id << " connected from " << peer);
    session->post(reply::welcome(id, token, journal_.isOpen() ? journal_.epoch() : 0));
    {
        std::lock_guard<std::mutex> guard(threadsMu_);
        ++activeClientThreads_;
    }
    try {
        session->startWriter();
        std::thread(&Server::clientThread, this, session).detach();
    } catch (const std::system_error& e) {
        LOG_ERROR("Cannot start thread for client " << id << ": " << e.what());
        finishSession(session);
    }
}

// Reader thread of one client: parse requests and dispatch them.
void Server::clientThread(std::shared_ptr<Session> session) {
    net::LineReader reader(protocol::kMaxLineLength);
    std::string line;
    std::string reason;
    for (;;) {
        const auto status = reader.readLine(session->fd(), line);
        if (status == net::LineReader::Status::Closed) {
            reason = "connection closed by peer (EOF)";
            break;
        }
        if (status == net::LineReader::Status::Error) {
            reason = std::string("socket error: ") + std::strerror(reader.lastError());
            break;
        }
        if (status == net::LineReader::Status::TooLong) {
            session->post(reply::error("LINE_TOO_LONG",
                                       "max=" + std::to_string(protocol::kMaxLineLength)));
            LOG_WARN("Client " << session->id() << " sent a line longer than "
                               << protocol::kMaxLineLength << " bytes - discarded");
            continue;
        }
        const protocol::ParseResult parsed = protocol::parseCommand(line);
        if (parsed.kind == protocol::ParseResult::Kind::Empty) continue;
        if (parsed.kind == protocol::ParseResult::Kind::Invalid) {
            session->post(parsed.error);
            LOG_WARN("Client " << session->id() << " sent an invalid request -> " << parsed.error);
            continue;
        }
        LOG_DEBUG("Client " << session->id() << " request: " << line);
        if (!dispatch(*session, parsed.command)) {
            reason = "client sent QUIT";
            break;
        }
    }
    if (stopping_.load()) reason = "server is shutting down";
    LOG_INFO("Client " << session->id() << " disconnected: " << reason);
    finishSession(session);
}

// Returns false when the session should end (QUIT).
bool Server::dispatch(Session& session, const protocol::Command& command) {
    const ClientId id = session.id();
    using protocol::CommandType;
    switch (command.type) {
        case CommandType::Lock: manager_.lock(id, command.argument); break;
        case CommandType::TryLock: manager_.tryLock(id, command.argument); break;
        case CommandType::Unlock: manager_.unlock(id, command.argument); break;
        case CommandType::UnlockAll: manager_.unlockAll(id); break;
        case CommandType::Cancel: manager_.cancel(id, command.argument); break;
        case CommandType::Resume: manager_.resume(id, command.argument); break;
        case CommandType::Status: manager_.sendStatus(id); break;
        case CommandType::Name: manager_.setName(id, command.argument); break;
        case CommandType::Ping: session.post(reply::pong()); break;
        case CommandType::Help: session.post(reply::multiLine("HELP", protocol::helpLines())); break;
        case CommandType::Quit: session.post(reply::bye()); return false;
    }
    return true;
}

// Runs exactly once per session, from that session's reader thread (or from
// acceptClient if the thread could not be created).
void Server::finishSession(const std::shared_ptr<Session>& session) {
    if (!session->markFinished()) return;
    // 1. Release locks / withdraw requests (may grant locks to other clients).
    manager_.disconnectClient(session->id());
    // 2. Stop routing messages to this session.
    {
        std::lock_guard<std::mutex> guard(sessionsMu_);
        sessions_.erase(session->id());
    }
    // 3. Flush pending output (e.g. "OK BYE") and stop the writer thread.
    //    The socket itself is closed when the last shared_ptr goes away.
    session->closeAndJoinWriter();
    session->shutdownSocket(SHUT_RDWR);
    std::lock_guard<std::mutex> guard(threadsMu_);
    --activeClientThreads_;
    threadsCv_.notify_all();
}

void Server::deliver(ClientId id, const std::string& message) {
    std::lock_guard<std::mutex> guard(sessionsMu_);
    const auto it = sessions_.find(id);
    if (it != sessions_.end()) it->second->post(message);
}

void Server::shutdownAllSessions() {
    ::close(listenFd_);
    listenFd_ = -1;
    std::size_t count = 0;
    {
        std::lock_guard<std::mutex> guard(sessionsMu_);
        count = sessions_.size();
        for (auto& entry : sessions_) {
            entry.second->post(reply::eventShutdown());
            // Ends the reader's recv() with EOF; it then runs normal cleanup.
            entry.second->shutdownSocket(SHUT_RD);
        }
    }
    LOG_INFO("Shutting down: closing " << count << " client session(s)");

    std::unique_lock<std::mutex> lock(threadsMu_);
    if (!threadsCv_.wait_for(lock, std::chrono::seconds(5),
                             [&] { return activeClientThreads_ == 0; })) {
        lock.unlock();
        LOG_WARN("Some client threads did not stop in time; forcing their sockets closed");
        {
            std::lock_guard<std::mutex> guard(sessionsMu_);
            for (auto& entry : sessions_) entry.second->shutdownSocket(SHUT_RDWR);
        }
        lock.lock();
        threadsCv_.wait_for(lock, std::chrono::seconds(5),
                            [&] { return activeClientThreads_ == 0; });
    }
    // Clients were told about the shutdown and have lost their sessions, so
    // locks still reserved for recovered sessions are released too.
    manager_.expireRecovered(true);
    if (journal_.isOpen()) {
        LOG_INFO("Server stopped. All locks released and journaled: a clean shutdown leaves "
                 "nothing to recover.");
    } else {
        LOG_INFO("Server stopped. Lock table discarded (locks are kept in memory only; "
                 "use --state-dir to survive crashes).");
    }
}

}  // namespace dlm

#pragma once
// Interactive command-line client for the lock server.
//
// Two threads:
//   * main thread     : reads commands from stdin, sends them, waits for the
//                       reply and prints it
//   * receiver thread : reads everything the server sends. "EVENT ..." lines
//                       (lock granted after waiting, deadlock abort, server
//                       shutdown) are printed immediately, even while the
//                       user is typing; replies are handed to the main thread.
//
// With --reconnect the receiver thread survives a server crash: it keeps
// trying to connect again and then sends RESUME <session> so a restarted
// server (started with --state-dir) gives this client its locks back.

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <iosfwd>
#include <mutex>
#include <set>
#include <string>
#include <thread>

#include "net.hpp"
#include "types.hpp"

namespace dlm {

struct ClientOptions {
    std::string host = "127.0.0.1";
    std::uint16_t port = 5050;
    std::string name;               // optional label, sent with NAME
    int responseTimeoutMs = 10000;  // how long to wait for a reply
    bool reconnect = false;         // reconnect + RESUME after the server crashes
    int reconnectTimeoutMs = 30000; // give up reconnecting after this long
};

class LockClient {
public:
    explicit LockClient(ClientOptions options);
    ~LockClient();
    LockClient(const LockClient&) = delete;
    LockClient& operator=(const LockClient&) = delete;

    // Returns the process exit code: 0 ok, 1 cannot connect, 3 connection lost.
    int run(std::istream& input);

private:
    void receiverLoop();
    void readLoop(int fd, net::LineReader& reader);
    bool reconnect(net::LineReader& reader);
    void handleEvent(const std::string& line);
    void trackReply(const std::string& firstLine);
    bool request(const std::string& line, std::string& reply);
    void waitForPending(long timeoutMs);
    void printReply(const std::string& reply);
    void print(const std::string& text);
    void printPrompt();
    std::string promptText() const;
    std::string prefix() const;

    ClientOptions options_;
    int fd_ = -1;
    bool interactive_ = false;
    std::thread receiver_;
    std::atomic<bool> quitting_{false};

    std::mutex mu_;  // protects the fields below
    std::condition_variable cv_;
    std::deque<std::string> replies_;
    std::string pending_;  // resource we are queued for ("" = none)
    std::set<std::string> held_;
    ClientId myId_ = kNoClient;
    std::string session_;     // session token from EVENT WELCOME (for RESUME)
    std::uint64_t epoch_ = 0;  // server incarnation from EVENT WELCOME
    bool connected_ = true;

    std::mutex printMu_;
    bool promptShown_ = false;  // guarded by printMu_
};

}  // namespace dlm

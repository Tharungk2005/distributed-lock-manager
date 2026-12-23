#include "client.hpp"

#include <sys/socket.h>
#include <unistd.h>

#include <cctype>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <sstream>
#include <vector>

#include "net.hpp"

namespace dlm {

namespace {

std::vector<std::string> split(const std::string& line) {
    std::istringstream in(line);
    std::vector<std::string> tokens;
    for (std::string t; in >> t;) tokens.push_back(t);
    return tokens;
}

std::string upper(std::string s) {
    for (char& c : s) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    return s;
}

bool startsWith(const std::string& s, const std::string& prefix) {
    return s.compare(0, prefix.size(), prefix) == 0;
}

// Value of "key=value" among the tokens, or "".
std::string field(const std::vector<std::string>& tokens, const std::string& key) {
    for (const auto& t : tokens)
        if (startsWith(t, key + "=")) return t.substr(key.size() + 1);
    return "";
}

// A short human explanation of a protocol line (printed after the raw line).
std::string explain(const std::string& line) {
    const auto t = split(line);
    if (t.size() < 2) return "";
    const std::string& kind = t[0];
    const std::string& what = t[1];
    const std::string res = t.size() > 2 ? t[2] : "";
    if (kind == "OK") {
        if (what == "GRANTED") return "you now hold lock '" + res + "'";
        if (what == "QUEUED")
            return "lock '" + res + "' is held by client " + field(t, "owner") + "; you are #" +
                   field(t, "position") + " in its queue. You will get an EVENT when it is granted";
        if (what == "RELEASED") return "lock '" + res + "' released";
        if (what == "RELEASED_ALL") return "released " + field(t, "count") + " lock(s)";
        if (what == "CANCELLED") return "your pending request for '" + res + "' was withdrawn";
        if (what == "BYE") return "session closed";
    } else if (kind == "ERR") {
        if (what == "BUSY") return "lock '" + res + "' is held by client " + field(t, "owner") + " (TRYLOCK does not wait)";
        if (what == "NOT_OWNER") return "you do not own '" + res + "' (owner: client " + field(t, "owner") + ")";
        if (what == "NOT_HELD") return "nobody holds '" + res + "'";
        if (what == "ALREADY_OWNER") return "you already hold '" + res + "' (locks are not re-entrant)";
        if (what == "ALREADY_WAITING") return "you are still waiting for '" + res + "'; use WAIT or CANCEL first";
        if (what == "NOT_WAITING") return "you have no pending request to cancel";
    } else if (kind == "EVENT") {
        if (what == "GRANTED")
            return "lock '" + res + "' is now YOURS (waited " + field(t, "waited_ms") + " ms)";
        if (what == "ABORTED")
            return "DEADLOCK! the server aborted your request for '" + res +
                   "' to break the cycle " + field(t, "cycle") +
                   ". You still hold your other locks: release them (UNLOCKALL) and retry";
        if (what == "SHUTDOWN") return "the lock server is shutting down";
        if (what == "EXPIRED")
            return "your hold on '" + res + "' timed out after " + field(t, "held_ms") +
                   " ms and the server released it (like a booking's payment window)";
        if (what == "WARNING")
            return "PREDICTED DEADLOCK RISK: you lock in the order " + field(t, "order") +
                   " but the opposite order " + field(t, "conflicts") +
                   " was used before. If both happen at the same time, they deadlock";
    }
    if (kind == "OK" && what == "RESUMED") {
        return "the restarted server gave back your locks: " + field(t, "locks");
    } else if (kind == "ERR") {
        if (what == "ORDER_VIOLATION")
            return "refused to prevent a deadlock: order " + field(t, "order") + " conflicts with " +
                   field(t, "conflicts") + ". Release your lock first and take them in that order";
        if (what == "UNKNOWN_SESSION") return "no recovered session with that token (nothing to resume)";
        if (what == "PERSISTENCE_OFF") return "the server keeps no journal (start it with --state-dir)";
        if (what == "RESUME_NOT_ALLOWED") return "RESUME must be sent before taking any lock";
    }
    return "";
}

}  // namespace

LockClient::LockClient(ClientOptions options) : options_(std::move(options)) {}

LockClient::~LockClient() {
    if (fd_ >= 0) ::shutdown(fd_, SHUT_RDWR);
    if (receiver_.joinable()) receiver_.join();
    if (fd_ >= 0) ::close(fd_);
}

std::string LockClient::prefix() const {
    if (!options_.name.empty()) return "[" + options_.name + "] ";
    return myId_ ? "[client " + std::to_string(myId_) + "] " : "[client] ";
}

void LockClient::print(const std::string& text) {
    std::lock_guard<std::mutex> guard(printMu_);
    // In a terminal, an asynchronous event may arrive while the prompt is
    // shown: erase the prompt line, print the event, then redraw the prompt.
    const bool redraw = interactive_ && promptShown_;
    if (redraw) std::cout << "\r\033[K";
    std::cout << prefix() << text << "\n";
    if (redraw) std::cout << promptText();
    std::cout.flush();
}

std::string LockClient::promptText() const {
    return (options_.name.empty() ? std::string("dlm") : options_.name) + "> ";
}

void LockClient::printPrompt() {
    std::lock_guard<std::mutex> guard(printMu_);
    std::cout << promptText() << std::flush;
    promptShown_ = true;
}

void LockClient::printReply(const std::string& reply) {
    std::istringstream in(reply);
    std::string first;
    std::getline(in, first);
    const std::string why = explain(first);
    print("<- " + first + (why.empty() ? "" : "   (" + why + ")"));
    for (std::string more; std::getline(in, more);) print("     " + more);
}

int LockClient::run(std::istream& input) {
    std::string error;
    fd_ = net::connectTo(options_.host, options_.port, error);
    if (fd_ < 0) {
        std::cerr << "error: cannot connect to lock server at " << options_.host << ":"
                  << options_.port << ": " << error << "\n"
                  << "hint: is the server running?  ./bin/lock_server --port " << options_.port
                  << "\n";
        return 1;
    }
    interactive_ = ::isatty(STDIN_FILENO) != 0;
    receiver_ = std::thread(&LockClient::receiverLoop, this);

    {   // The server greets every connection with EVENT WELCOME client=<id>.
        std::unique_lock<std::mutex> lock(mu_);
        if (!cv_.wait_for(lock, std::chrono::seconds(5),
                          [&] { return myId_ != kNoClient || !connected_; }) ||
            !connected_) {
            lock.unlock();
            std::cerr << "error: server did not send a greeting\n";
            return 1;
        }
    }
    print("connected to " + options_.host + ":" + std::to_string(options_.port) +
          " as client id " + std::to_string(myId_) + " (process id " +
          std::to_string(::getpid()) + ", session " + session_ + ")");
    if (!options_.name.empty()) {
        std::string reply;
        if (!request("NAME " + options_.name, reply) || !startsWith(reply, "OK")) {
            print("warning: server rejected the name: " + reply);
        }
    }
    if (interactive_) print("type HELP for commands, QUIT to exit");

    std::string line;
    for (;;) {
        if (interactive_) printPrompt();
        if (!std::getline(input, line)) line = "QUIT";  // end of input => clean exit
        {
            std::lock_guard<std::mutex> guard(printMu_);
            promptShown_ = false;  // the user pressed Enter: cursor is on a new line
        }
        const auto tokens = split(line);
        if (tokens.empty()) continue;
        const std::string verb = upper(tokens[0]);
        if (!interactive_) print("-> " + line);  // echo commands in scripted mode

        if (verb == "QUIT" || verb == "EXIT") {
            quitting_ = true;
            std::string reply;
            request("QUIT", reply);
            break;
        }
        if (verb == "SLEEP") {  // local: pause a script (milliseconds)
            const long ms = tokens.size() > 1 ? std::strtol(tokens[1].c_str(), nullptr, 10) : 1000;
            std::this_thread::sleep_for(std::chrono::milliseconds(ms));
            continue;
        }
        if (verb == "WAIT") {  // local: block until the pending LOCK is resolved
            waitForPending(tokens.size() > 1 ? std::strtol(tokens[1].c_str(), nullptr, 10) : 60000);
            continue;
        }
        if (verb == "HELP") {
            print("client-only commands: WAIT [ms] (block until your queued LOCK is granted/aborted), "
                  "SLEEP <ms>, EXIT");
        }
        std::string reply;
        if (!request(line, reply)) {
            std::lock_guard<std::mutex> guard(mu_);
            if (!connected_ && options_.reconnect) {
                print("(not connected right now - reconnecting; send the command again "
                      "once reconnected)");
                continue;
            }
            if (!connected_) break;
            print("error: no reply from server within " +
                  std::to_string(options_.responseTimeoutMs) + " ms");
        }
        // The reply was already printed by the receiver thread.
    }

    std::lock_guard<std::mutex> guard(mu_);
    return connected_ || quitting_ ? 0 : 3;
}

bool LockClient::request(const std::string& line, std::string& reply) {
    int fd = -1;
    {
        std::lock_guard<std::mutex> guard(mu_);
        if (!connected_) return false;
        fd = fd_;
    }
    if (!net::sendLine(fd, line)) return false;
    std::unique_lock<std::mutex> lock(mu_);
    if (!cv_.wait_for(lock, std::chrono::milliseconds(options_.responseTimeoutMs),
                      [&] { return !replies_.empty() || !connected_; }) ||
        replies_.empty()) {
        return false;
    }
    reply = replies_.front();
    replies_.pop_front();
    return true;
}

void LockClient::waitForPending(long timeoutMs) {
    std::unique_lock<std::mutex> lock(mu_);
    if (pending_.empty()) {
        lock.unlock();
        print("(nothing to wait for: no queued LOCK request)");
        return;
    }
    const std::string resource = pending_;
    lock.unlock();
    print("waiting for lock '" + resource + "' ...");
    lock.lock();
    if (!cv_.wait_for(lock, std::chrono::milliseconds(timeoutMs),
                      [&] { return pending_.empty() || !connected_; })) {
        lock.unlock();
        print("WAIT timed out; still queued for '" + resource + "'");
    }
}

// Update the local view of held/pending locks from a reply. Runs in the
// receiver thread, in the same order the server sent the lines.
void LockClient::trackReply(const std::string& firstLine) {
    const auto t = split(firstLine);
    if (t.size() < 2 || t[0] != "OK") return;
    std::lock_guard<std::mutex> guard(mu_);
    if (t[1] == "GRANTED" && t.size() > 2) held_.insert(t[2]);
    else if (t[1] == "QUEUED" && t.size() > 2) pending_ = t[2];
    else if (t[1] == "RELEASED" && t.size() > 2) held_.erase(t[2]);
    else if (t[1] == "RELEASED_ALL") held_.clear();
    else if (t[1] == "CANCELLED") pending_.clear();
    else if (t[1] == "RESUMED") {
        held_.clear();
        const std::string locks = field(t, "locks");
        std::istringstream in(locks == "-" ? "" : locks);
        for (std::string r; std::getline(in, r, ',');) held_.insert(r);
        session_ = field(t, "session");
    }
}

void LockClient::handleEvent(const std::string& line) {
    const auto t = split(line);
    const std::string what = t.size() > 1 ? t[1] : "";
    const std::string res = t.size() > 2 ? t[2] : "";
    if (what == "WELCOME") {
        std::lock_guard<std::mutex> guard(mu_);
        myId_ = std::strtoull(field(t, "client").c_str(), nullptr, 10);
        session_ = field(t, "session");
        epoch_ = std::strtoull(field(t, "epoch").c_str(), nullptr, 10);
        cv_.notify_all();
        return;
    }
    {
        std::lock_guard<std::mutex> guard(mu_);
        if (what == "GRANTED") {
            held_.insert(res);
            if (pending_ == res) pending_.clear();
        } else if (what == "ABORTED") {
            if (pending_ == res) pending_.clear();
        } else if (what == "EXPIRED") {
            held_.erase(res);
        }
    }
    cv_.notify_all();
    const std::string why = explain(line);
    print("*** " + line + (why.empty() ? "" : "\n" + prefix() + "*** " + why));
}

void LockClient::receiverLoop() {
    auto reader = std::make_unique<net::LineReader>(64 * 1024);
    int fd = fd_;
    for (;;) {
        readLoop(fd, *reader);
        {
            std::lock_guard<std::mutex> guard(mu_);
            connected_ = false;
        }
        cv_.notify_all();
        if (quitting_.load()) return;
        if (options_.reconnect) {
            reader = std::make_unique<net::LineReader>(64 * 1024);
            if (reconnect(*reader)) {
                std::lock_guard<std::mutex> guard(mu_);
                fd = fd_;
                continue;
            }
        }
        // The main thread may be blocked reading the keyboard; there is nothing
        // useful left to do without a server, so exit right away.
        print("*** connection to the lock server was lost (server stopped or crashed). Exiting.");
        std::cout << std::endl;
        std::_Exit(3);
    }
}

// The server went away. Keep trying to connect; once connected, ask the
// (restarted) server for the locks of the old session with RESUME. Runs in
// the receiver thread while connected_ is false, so the main thread sends
// nothing in the meantime.
bool LockClient::reconnect(net::LineReader& reader) {
    std::string oldSession, pending;
    std::set<std::string> held;
    {
        std::lock_guard<std::mutex> guard(mu_);
        oldSession = session_;
        pending = pending_;
        held = held_;
        replies_.clear();
    }
    std::string heldText;
    for (const auto& r : held) heldText += (heldText.empty() ? "" : ",") + r;
    print("*** connection to the lock server was lost. Reconnecting for up to " +
          std::to_string(options_.reconnectTimeoutMs / 1000) + " s (you held: " +
          (heldText.empty() ? "nothing" : heldText) + ") ...");

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(options_.reconnectTimeoutMs);
    int fd = -1;
    std::string error;
    while (fd < 0 && !quitting_.load() && std::chrono::steady_clock::now() < deadline) {
        fd = net::connectTo(options_.host, options_.port, error);
        if (fd < 0) std::this_thread::sleep_for(std::chrono::milliseconds(250));
    }
    if (fd < 0) {
        print("*** could not reconnect within " + std::to_string(options_.reconnectTimeoutMs / 1000) +
              " s: " + error);
        return false;
    }
    // Synchronous handshake: greeting, RESUME, NAME. Only this thread reads.
    auto nextReply = [&](std::string& out) {
        while (reader.readLine(fd, out) == net::LineReader::Status::Line)
            if (!startsWith(out, "EVENT ")) return true;
        return false;
    };
    std::string welcome, resumeReply, nameReply;
    if (reader.readLine(fd, welcome) != net::LineReader::Status::Line ||
        !startsWith(welcome, "EVENT WELCOME") || !net::sendLine(fd, "RESUME " + oldSession) ||
        !nextReply(resumeReply) ||
        (!options_.name.empty() &&
         (!net::sendLine(fd, "NAME " + options_.name) || !nextReply(nameReply)))) {
        ::close(fd);
        print("*** reconnected, but the handshake with the server failed");
        return false;
    }
    const auto w = split(welcome);
    const auto r = split(resumeReply);
    const bool resumed = r.size() > 1 && r[0] == "OK" && r[1] == "RESUMED";
    int oldFd;
    {
        std::lock_guard<std::mutex> guard(mu_);
        myId_ = std::strtoull(field(w, "client").c_str(), nullptr, 10);
        epoch_ = std::strtoull(field(w, "epoch").c_str(), nullptr, 10);
        session_ = resumed ? oldSession : field(w, "session");
        held_.clear();
        pending_.clear();
        if (resumed) {
            const std::string locks = field(r, "locks");
            std::istringstream in(locks == "-" ? "" : locks);
            for (std::string res; std::getline(in, res, ',');) held_.insert(res);
        }
        oldFd = fd_;
        fd_ = fd;
        connected_ = true;
    }
    ::close(oldFd);
    cv_.notify_all();
    print("*** reconnected as client id " + std::to_string(myId_) + " (server epoch " +
          std::to_string(epoch_) + ")");
    printReply(resumeReply);
    if (resumed) {
        print("*** crash recovery worked: you still own " +
              (field(r, "locks") == "-" ? std::string("no locks") : field(r, "locks")));
    } else if (!held.empty()) {
        print("*** WARNING: your locks [" + heldText + "] could NOT be recovered; "
              "assume another client may own them now");
    }
    if (!pending.empty()) {
        print("*** your queued request for '" + pending + "' was lost in the crash; "
              "send LOCK " + pending + " again");
    }
    if (interactive_) printPrompt();
    return true;
}

void LockClient::readLoop(int fd, net::LineReader& reader) {
    std::string line;
    bool ok = true;
    while (ok && reader.readLine(fd, line) == net::LineReader::Status::Line) {
        if (startsWith(line, "EVENT ")) {
            handleEvent(line);
            continue;
        }
        // Multi-line replies: "OK STATUS <n>" / "OK HELP <n>" + n lines.
        std::string block = line;
        const auto t = split(line);
        if (t.size() == 3 && t[0] == "OK" && (t[1] == "STATUS" || t[1] == "HELP")) {
            const long extra = std::strtol(t[2].c_str(), nullptr, 10);
            for (long i = 0; i < extra; ++i) {
                std::string more;
                if (reader.readLine(fd, more) != net::LineReader::Status::Line) {
                    ok = false;
                    break;
                }
                block += "\n" + more;
            }
        }
        trackReply(line);
        // Print here (not in the main thread) so the screen shows replies and
        // events in exactly the order the server sent them.
        printReply(block);
        {
            std::lock_guard<std::mutex> guard(mu_);
            replies_.push_back(block);
        }
        cv_.notify_all();
    }
}

}  // namespace dlm

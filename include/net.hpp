#pragma once
// Thin wrappers around POSIX TCP sockets.
//
// TCP is a byte stream: one send() may arrive as several recv() calls, and
// several send() calls may arrive in one recv(). LineReader re-assembles the
// stream into newline-terminated messages, and sendAll() loops until every
// byte has been written.

#include <cstddef>
#include <cstdint>
#include <string>

namespace dlm::net {

// Write the whole buffer, retrying on partial writes and EINTR.
// Uses MSG_NOSIGNAL so a dead peer gives EPIPE instead of killing the process.
bool sendAll(int fd, const char* data, std::size_t length);
bool sendLine(int fd, const std::string& line);  // appends '\n'

// Connect to host:port. Returns a socket fd, or -1 with `error` filled in.
int connectTo(const std::string& host, std::uint16_t port, std::string& error);

// Create a listening socket (SO_REUSEADDR set). port 0 = pick a free port.
int listenOn(const std::string& bindAddress, std::uint16_t port, int backlog,
             std::string& error);

// Port a bound socket is actually using (useful when listening on port 0).
std::uint16_t localPort(int fd);

// "ip:port" of the remote end of a connected socket.
std::string peerName(int fd);

// TCP_NODELAY (small request/response messages must not be delayed by
// Nagle's algorithm) and a send timeout so a client that stops reading can
// never block a server thread forever.
void configureConnectedSocket(int fd, int sendTimeoutSeconds);

// Splits a TCP byte stream into lines.
class LineReader {
public:
    enum class Status {
        Line,     // `out` holds one complete line (without "\n" or "\r\n")
        TooLong,  // a line exceeded maxLine bytes; it is discarded up to its '\n'
        Closed,   // peer closed the connection (recv returned 0)
        Error     // recv failed; see lastError()
    };

    explicit LineReader(std::size_t maxLine) : maxLine_(maxLine) {}

    // Blocks until one of the Status events above happens.
    Status readLine(int fd, std::string& out);
    int lastError() const { return lastErrno_; }

private:
    std::string buffer_;      // bytes received but not yet returned
    std::size_t maxLine_;
    bool discarding_ = false;  // skipping the rest of an over-long line
    int lastErrno_ = 0;
};

}  // namespace dlm::net

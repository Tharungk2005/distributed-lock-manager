#include "net.hpp"

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

namespace dlm::net {

bool sendAll(int fd, const char* data, std::size_t length) {
    while (length > 0) {
        const ssize_t n = ::send(fd, data, length, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) continue;  // interrupted by a signal: retry
            return false;                  // EPIPE, ECONNRESET, EAGAIN (send timeout)...
        }
        // A partial write is normal for TCP: advance and send the rest.
        data += n;
        length -= static_cast<std::size_t>(n);
    }
    return true;
}

bool sendLine(int fd, const std::string& line) {
    const std::string framed = line + "\n";
    return sendAll(fd, framed.data(), framed.size());
}

int connectTo(const std::string& host, std::uint16_t port, std::string& error) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* results = nullptr;
    const std::string service = std::to_string(port);
    const int rc = ::getaddrinfo(host.c_str(), service.c_str(), &hints, &results);
    if (rc != 0) {
        error = std::string("cannot resolve host '") + host + "': " + ::gai_strerror(rc);
        return -1;
    }
    int fd = -1;
    error = "no usable address";
    for (addrinfo* ai = results; ai != nullptr; ai = ai->ai_next) {
        fd = ::socket(ai->ai_family, ai->ai_socktype | SOCK_CLOEXEC, ai->ai_protocol);
        if (fd < 0) {
            error = std::strerror(errno);
            continue;
        }
        if (::connect(fd, ai->ai_addr, ai->ai_addrlen) == 0) break;
        error = std::strerror(errno);
        ::close(fd);
        fd = -1;
    }
    ::freeaddrinfo(results);
    if (fd >= 0) {
        const int one = 1;
        ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    }
    return fd;
}

int listenOn(const std::string& bindAddress, std::uint16_t port, int backlog,
             std::string& error) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    addrinfo* results = nullptr;
    const std::string service = std::to_string(port);
    const int rc = ::getaddrinfo(bindAddress.c_str(), service.c_str(), &hints, &results);
    if (rc != 0) {
        error = std::string("invalid bind address '") + bindAddress + "': " + ::gai_strerror(rc);
        return -1;
    }
    int fd = -1;
    error = "no usable address";
    for (addrinfo* ai = results; ai != nullptr; ai = ai->ai_next) {
        fd = ::socket(ai->ai_family, ai->ai_socktype | SOCK_CLOEXEC, ai->ai_protocol);
        if (fd < 0) {
            error = std::strerror(errno);
            continue;
        }
        // Allows an immediate restart on the same port while old connections
        // are still in TIME_WAIT.
        const int one = 1;
        ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
        if (::bind(fd, ai->ai_addr, ai->ai_addrlen) == 0 && ::listen(fd, backlog) == 0) break;
        error = std::string("cannot listen on port ") + service + ": " + std::strerror(errno);
        ::close(fd);
        fd = -1;
    }
    ::freeaddrinfo(results);
    return fd;
}

std::uint16_t localPort(int fd) {
    sockaddr_storage addr{};
    socklen_t len = sizeof addr;
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) != 0) return 0;
    if (addr.ss_family == AF_INET)
        return ntohs(reinterpret_cast<sockaddr_in*>(&addr)->sin_port);
    if (addr.ss_family == AF_INET6)
        return ntohs(reinterpret_cast<sockaddr_in6*>(&addr)->sin6_port);
    return 0;
}

std::string peerName(int fd) {
    sockaddr_storage addr{};
    socklen_t len = sizeof addr;
    if (::getpeername(fd, reinterpret_cast<sockaddr*>(&addr), &len) != 0) return "?";
    char host[INET6_ADDRSTRLEN] = "?";
    std::uint16_t port = 0;
    if (addr.ss_family == AF_INET) {
        auto* in = reinterpret_cast<sockaddr_in*>(&addr);
        ::inet_ntop(AF_INET, &in->sin_addr, host, sizeof host);
        port = ntohs(in->sin_port);
    } else if (addr.ss_family == AF_INET6) {
        auto* in6 = reinterpret_cast<sockaddr_in6*>(&addr);
        ::inet_ntop(AF_INET6, &in6->sin6_addr, host, sizeof host);
        port = ntohs(in6->sin6_port);
    }
    return std::string(host) + ":" + std::to_string(port);
}

void configureConnectedSocket(int fd, int sendTimeoutSeconds) {
    const int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    timeval tv{};
    tv.tv_sec = sendTimeoutSeconds;
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
}

LineReader::Status LineReader::readLine(int fd, std::string& out) {
    char chunk[4096];
    for (;;) {
        const std::size_t newline = buffer_.find('\n');
        if (discarding_) {
            // Skip the remainder of an over-long line up to and including '\n'.
            if (newline == std::string::npos) {
                buffer_.clear();
            } else {
                buffer_.erase(0, newline + 1);
                discarding_ = false;
                continue;
            }
        } else if (newline != std::string::npos) {
            // A complete line is available (it may have arrived in many recv()
            // calls, or together with other lines in a single recv()).
            out.assign(buffer_, 0, newline);
            buffer_.erase(0, newline + 1);
            if (!out.empty() && out.back() == '\r') out.pop_back();  // accept CRLF
            if (out.size() > maxLine_) return Status::TooLong;
            return Status::Line;
        } else if (buffer_.size() > maxLine_) {
            // No newline yet and already too long: never buffer unbounded data.
            buffer_.clear();
            discarding_ = true;
            return Status::TooLong;
        }

        const ssize_t n = ::recv(fd, chunk, sizeof chunk, 0);
        if (n == 0) return Status::Closed;  // orderly shutdown (FIN) by the peer
        if (n < 0) {
            if (errno == EINTR) continue;
            lastErrno_ = errno;
            return Status::Error;  // e.g. ECONNRESET after a crash
        }
        buffer_.append(chunk, static_cast<std::size_t>(n));
    }
}

}  // namespace dlm::net

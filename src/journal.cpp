#include "journal.hpp"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cctype>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <set>
#include <sstream>
#include <vector>

#include "logger.hpp"

namespace dlm {

namespace {

constexpr const char* kJournalFile = "dlm.journal";
constexpr const char* kLockFile = "dlm.lock";

std::vector<std::string> split(const std::string& line) {
    std::istringstream in(line);
    std::vector<std::string> tokens;
    for (std::string t; in >> t;) tokens.push_back(t);
    return tokens;
}

bool writeAll(int fd, const std::string& data) {
    std::size_t done = 0;
    while (done < data.size()) {
        const ssize_t n = ::write(fd, data.data() + done, data.size() - done);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        done += static_cast<std::size_t>(n);
    }
    return true;
}

// fsync the directory so that a rename inside it is itself durable.
void syncDirectory(const std::string& dir) {
    const int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) return;
    ::fsync(fd);
    ::close(fd);
}

}  // namespace

Journal::~Journal() {
    if (fd_ >= 0) ::close(fd_);
    if (dirLockFd_ >= 0) ::close(dirLockFd_);  // also drops the flock
}

// ---------------------------------------------------------------------------
// Line encoding
// ---------------------------------------------------------------------------

std::uint32_t Journal::crc32(const std::string& data) {
    // Standard CRC-32 (IEEE 802.3, reflected polynomial 0xEDB88320).
    static std::uint32_t table[256];
    static const bool ready = [] {
        for (std::uint32_t i = 0; i < 256; ++i) {
            std::uint32_t c = i;
            for (int k = 0; k < 8; ++k) c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            table[i] = c;
        }
        return true;
    }();
    (void)ready;
    std::uint32_t crc = 0xFFFFFFFFu;
    for (unsigned char ch : data) crc = table[(crc ^ ch) & 0xFFu] ^ (crc >> 8);
    return crc ^ 0xFFFFFFFFu;
}

std::string Journal::encode(const std::string& body) {
    char hex[9];
    std::snprintf(hex, sizeof hex, "%08x", crc32(body));
    return body + " *" + hex;
}

bool Journal::decode(const std::string& line, std::string& body) {
    const std::size_t star = line.rfind(" *");
    if (star == std::string::npos || line.size() != star + 2 + 8) return false;
    const std::string hex = line.substr(star + 2);
    for (char c : hex)
        if (!std::isxdigit(static_cast<unsigned char>(c))) return false;
    body = line.substr(0, star);
    return std::strtoul(hex.c_str(), nullptr, 16) == crc32(body);
}

// ---------------------------------------------------------------------------
// Startup: lock the directory, replay, compact
// ---------------------------------------------------------------------------

bool Journal::open(const std::string& dir, bool syncEachRecord, RecoveredState& state,
                   std::string& error) {
    dir_ = dir;
    path_ = dir + "/" + kJournalFile;
    sync_ = syncEachRecord;

    if (::mkdir(dir.c_str(), 0755) != 0 && errno != EEXIST) {
        error = "cannot create state directory " + dir + ": " + std::strerror(errno);
        return false;
    }
    // flock() is released by the kernel when the process dies, so a crashed
    // server never leaves a stale lock behind - but a second server started
    // on the same directory by mistake is refused.
    const std::string lockPath = dir + "/" + kLockFile;
    dirLockFd_ = ::open(lockPath.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (dirLockFd_ < 0) {
        error = "cannot open " + lockPath + ": " + std::strerror(errno);
        return false;
    }
    if (::flock(dirLockFd_, LOCK_EX | LOCK_NB) != 0) {
        error = "state directory " + dir + " is already used by another lock_server";
        return false;
    }

    // ---- replay ----------------------------------------------------------
    std::uint64_t previousEpoch = 0;
    std::ifstream in(path_);
    if (in) {
        state.journalFound = true;
        std::string line;
        std::size_t lineNo = 0;
        bool broken = false;
        while (std::getline(in, line)) {
            ++lineNo;
            if (broken) {
                ++state.recordsDiscarded;
                continue;
            }
            std::string body;
            const auto t = decode(line, body) ? split(body) : std::vector<std::string>{};
            bool ok = !t.empty();
            if (ok && lineNo == 1) {
                ok = t[0] == "E" && t.size() == 2;
                if (ok) previousEpoch = std::strtoull(t[1].c_str(), nullptr, 10);
            } else if (ok && t[0] == "G" && t.size() == 3) {
                state.owners[t[1]] = t[2];
            } else if (ok && t[0] == "R" && t.size() == 2) {
                state.owners.erase(t[1]);
            } else if (ok && t[0] == "N" && t.size() == 3) {
                state.names[t[1]] = t[2];
            } else {
                ok = false;
            }
            if (!ok) {
                // Everything after the first bad line is untrustworthy: the
                // order of records matters, so a gap cannot be skipped.
                broken = true;
                ++state.recordsDiscarded;
                LOG_WARN("Journal line " << lineNo << " is incomplete or corrupt (torn write?)"
                                         << " - it and every later line are ignored");
                continue;
            }
            ++state.recordsReplayed;
        }
    }
    // Keep only the names of sessions that still own something.
    std::set<std::string> owning;
    for (const auto& entry : state.owners) owning.insert(entry.second);
    for (auto it = state.names.begin(); it != state.names.end();)
        it = owning.count(it->first) ? std::next(it) : state.names.erase(it);

    epoch_ = previousEpoch + 1;
    state.epoch = epoch_;
    owners_ = state.owners;
    names_ = state.names;

    // ---- compact: the new journal starts as a snapshot of this state -----
    if (!writeSnapshot(error)) return false;
    return true;
}

bool Journal::writeSnapshot(std::string& error) {
    const std::string tmp = path_ + ".tmp";
    const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        error = "cannot write " + tmp + ": " + std::strerror(errno);
        return false;
    }
    std::string data = encode("E " + std::to_string(epoch_)) + "\n";
    std::set<std::string> owning;
    for (const auto& [resource, session] : owners_) {
        data += encode("G " + resource + " " + session) + "\n";
        owning.insert(session);
    }
    for (const auto& [session, name] : names_)
        if (owning.count(session)) data += encode("N " + session + " " + name) + "\n";
    const bool ok = writeAll(fd, data) && ::fsync(fd) == 0;
    const int err = errno;
    ::close(fd);
    if (!ok || ::rename(tmp.c_str(), path_.c_str()) != 0) {
        error = "cannot write snapshot " + path_ + ": " + std::strerror(ok ? errno : err);
        return false;
    }
    syncDirectory(dir_);

    if (fd_ >= 0) ::close(fd_);
    fd_ = ::open(path_.c_str(), O_WRONLY | O_APPEND | O_CLOEXEC);
    if (fd_ < 0) {
        error = "cannot open " + path_ + ": " + std::strerror(errno);
        return false;
    }
    for (auto it = names_.begin(); it != names_.end();)
        it = owning.count(it->first) ? std::next(it) : names_.erase(it);
    sinceCompaction_ = 0;
    ++compactions_;
    return true;
}

// ---------------------------------------------------------------------------
// Appending records (LockManager mutex held)
// ---------------------------------------------------------------------------

void Journal::recordGrant(const std::string& resource, const std::string& session) {
    owners_[resource] = session;
    append("G " + resource + " " + session);
}

void Journal::recordRelease(const std::string& resource) {
    owners_.erase(resource);
    append("R " + resource);
}

void Journal::recordName(const std::string& session, const std::string& name) {
    names_[session] = name;
    append("N " + session + " " + name);
}

void Journal::append(const std::string& body) {
    if (fd_ < 0) return;
    // One write() per record: after a crash only the last line can be torn.
    const std::string line = encode(body) + "\n";
    if (!writeAll(fd_, line) || (sync_ && ::fdatasync(fd_) != 0)) {
        ++writeErrors_;
        LOG_ERROR("Journal write failed: " << std::strerror(errno)
                                           << " - crash recovery may miss this change");
        return;
    }
    ++recordsWritten_;
    if (++sinceCompaction_ >= compactEvery_) {
        std::string error;
        if (!writeSnapshot(error)) {
            ++writeErrors_;
            LOG_ERROR("Journal compaction failed: " << error);
        } else {
            LOG_DEBUG("Journal compacted to " << owners_.size() << " lock record(s)");
        }
    }
}

}  // namespace dlm

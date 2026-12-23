#pragma once
// Write-ahead journal of lock ownership, used to survive a server crash.
//
// Without it the lock table lives only in memory: if the lock_server process
// dies (kill -9, segfault, power cut of the process) every client silently
// loses its locks. With --state-dir the server appends one record per state
// change to <state-dir>/dlm.journal BEFORE the client is told about the
// change (write-ahead rule), and replays the file when it starts again.
//
// Record format: one line per record, the body followed by " *" and the
// CRC-32 of the body in hex. Every line is written with a single write()
// call, so a crash can only leave the LAST line incomplete ("torn write");
// the checksum detects that (and any other corruption) and replay stops
// there.
//
//   E <epoch>                   header: incarnation number of the server
//   G <resource> <session>      lock granted to the session token
//   R <resource>                lock released
//   N <session> <name>          display name of a session (for the logs)
//
// Only ownership is persisted. Wait queues are not: a waiter is told nothing
// about a lock yet, so after a crash it simply sends LOCK again.
//
// Compaction: replaying a long history is slow, so the journal is rewritten
// as a snapshot (header + one G line per owned lock) when the server starts
// and every `compactEvery` records. The snapshot is written to a temporary
// file, fsync'ed and atomically renamed over the old journal, so a crash
// during compaction leaves either the old or the new file, never a mix.
//
// Thread safety: none of its own. The LockManager calls it with its mutex
// held, which also keeps journal order identical to the real order of
// state changes.

#include <cstddef>
#include <cstdint>
#include <map>
#include <string>

namespace dlm {

// What the previous incarnation left behind.
struct RecoveredState {
    std::uint64_t epoch = 0;                    // epoch of the NEW incarnation
    std::map<std::string, std::string> owners;  // resource -> session token
    std::map<std::string, std::string> names;   // session token -> display name
    bool journalFound = false;
    std::size_t recordsReplayed = 0;
    std::size_t recordsDiscarded = 0;  // torn or corrupt lines at the end
};

class Journal {
public:
    Journal() = default;
    ~Journal();
    Journal(const Journal&) = delete;
    Journal& operator=(const Journal&) = delete;

    // Takes an exclusive lock on the state directory (two servers must never
    // share one journal), replays the journal into `state`, starts a new
    // epoch and writes a compacted snapshot. Creates `dir` if needed.
    bool open(const std::string& dir, bool syncEachRecord, RecoveredState& state,
              std::string& error);
    bool isOpen() const { return fd_ >= 0; }
    std::uint64_t epoch() const { return epoch_; }
    const std::string& path() const { return path_; }

    void recordGrant(const std::string& resource, const std::string& session);
    void recordRelease(const std::string& resource);
    void recordName(const std::string& session, const std::string& name);

    void setCompactEvery(std::size_t records) { compactEvery_ = records ? records : 1; }
    std::uint64_t recordsWritten() const { return recordsWritten_; }
    std::uint64_t compactions() const { return compactions_; }
    std::uint64_t writeErrors() const { return writeErrors_; }

    // Line encoding, public for the unit tests.
    static std::uint32_t crc32(const std::string& data);
    static std::string encode(const std::string& body);
    static bool decode(const std::string& line, std::string& body);

private:
    void append(const std::string& body);
    bool writeSnapshot(std::string& error);

    int fd_ = -1;      // journal, opened O_APPEND
    int dirLockFd_ = -1;
    std::string dir_;
    std::string path_;
    bool sync_ = false;
    std::uint64_t epoch_ = 0;
    std::size_t compactEvery_ = 10000;
    std::size_t sinceCompaction_ = 0;
    std::uint64_t recordsWritten_ = 0;
    std::uint64_t compactions_ = 0;
    std::uint64_t writeErrors_ = 0;

    // Mirror of what the journal describes, so a snapshot can be written
    // without asking the LockManager.
    std::map<std::string, std::string> owners_;
    std::map<std::string, std::string> names_;
};

}  // namespace dlm

#pragma once
// The DLM/1.0 text protocol (see docs/PROTOCOL.md for the full specification).
//
// Every message is one line of printable ASCII terminated by '\n'.
//   client -> server : COMMAND [argument]
//   server -> client : "OK ..."    success reply to the previous command
//                      "ERR ..."   error reply to the previous command
//                      "EVENT ..." asynchronous notification (lock granted
//                                  after waiting, request aborted, shutdown)
// Multi-line replies start with "OK STATUS <n>" or "OK HELP <n>" and are
// followed by exactly n lines.

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "types.hpp"

namespace dlm::protocol {

constexpr const char* kVersion = "DLM/1.0";
constexpr std::size_t kMaxLineLength = 256;     // bytes, excluding '\n'
constexpr std::size_t kMaxResourceLength = 64;  // lock name
constexpr std::size_t kMaxClientNameLength = 32;

enum class CommandType {
    Lock,       // LOCK <resource>     blocking acquire (QUEUED, later EVENT GRANTED)
    TryLock,    // TRYLOCK <resource>  non-blocking acquire
    Unlock,     // UNLOCK <resource>
    UnlockAll,  // UNLOCKALL
    Cancel,     // CANCEL [resource]   withdraw the pending LOCK request
    Resume,     // RESUME <session>    reclaim your locks after a server crash
    Status,     // STATUS
    Name,       // NAME <label>        human-readable label for logs
    Ping,       // PING
    Help,       // HELP
    Quit        // QUIT
};

struct Command {
    CommandType type = CommandType::Ping;
    std::string argument;  // resource or name; empty if none
};

struct ParseResult {
    enum class Kind { Ok, Empty, Invalid } kind = Kind::Empty;
    Command command;
    std::string error;  // complete "ERR ..." reply when kind == Invalid
};

ParseResult parseCommand(const std::string& line);

// Resource names: 1..64 chars from [A-Za-z0-9_.:-]. Case-sensitive.
bool isValidResourceName(const std::string& name, std::string* why = nullptr);
// Client names: 1..32 chars from the same character set.
bool isValidClientName(const std::string& name, std::string* why = nullptr);

std::vector<std::string> helpLines();

// Builders for every server -> client message, so the wire format is defined
// in exactly one place.
namespace reply {
std::string welcome(ClientId id, const std::string& session, std::uint64_t epoch);
std::string resumed(const std::string& session, const std::vector<std::string>& resources);
std::string granted(const std::string& resource);
std::string queued(const std::string& resource, ClientId owner, std::size_t position);
std::string released(const std::string& resource);
std::string releasedAll(const std::vector<std::string>& resources);
std::string cancelled(const std::string& resource);
std::string named(const std::string& name);
std::string pong();
std::string bye();
std::string error(const std::string& code, const std::string& detail);
std::string multiLine(const std::string& kind, const std::vector<std::string>& lines);
std::string eventGranted(const std::string& resource, long long waitedMs);
std::string eventAborted(const std::string& resource, const std::string& cycle);
std::string eventShutdown();
std::string eventWarning(const std::string& order, const std::string& conflict);
std::string eventExpired(const std::string& resource, long long heldMs);
}  // namespace reply

}  // namespace dlm::protocol

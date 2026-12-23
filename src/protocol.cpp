#include "protocol.hpp"

#include <cctype>
#include <sstream>

namespace dlm::protocol {

namespace {

struct CommandSpec {
    const char* verb;
    CommandType type;
    int minArgs;
    int maxArgs;
    enum class ArgKind { None, Resource, ClientName } argKind;
    const char* usage;
};

const CommandSpec kCommands[] = {
    {"LOCK", CommandType::Lock, 1, 1, CommandSpec::ArgKind::Resource, "LOCK <resource>"},
    {"TRYLOCK", CommandType::TryLock, 1, 1, CommandSpec::ArgKind::Resource, "TRYLOCK <resource>"},
    {"UNLOCK", CommandType::Unlock, 1, 1, CommandSpec::ArgKind::Resource, "UNLOCK <resource>"},
    {"UNLOCKALL", CommandType::UnlockAll, 0, 0, CommandSpec::ArgKind::None, "UNLOCKALL"},
    {"CANCEL", CommandType::Cancel, 0, 1, CommandSpec::ArgKind::Resource, "CANCEL [resource]"},
    {"RESUME", CommandType::Resume, 1, 1, CommandSpec::ArgKind::Resource, "RESUME <session>"},
    {"STATUS", CommandType::Status, 0, 0, CommandSpec::ArgKind::None, "STATUS"},
    {"NAME", CommandType::Name, 1, 1, CommandSpec::ArgKind::ClientName, "NAME <label>"},
    {"PING", CommandType::Ping, 0, 0, CommandSpec::ArgKind::None, "PING"},
    {"HELP", CommandType::Help, 0, 0, CommandSpec::ArgKind::None, "HELP"},
    {"QUIT", CommandType::Quit, 0, 0, CommandSpec::ArgKind::None, "QUIT"},
};

bool isNameChar(char c) {
    return std::isalnum(static_cast<unsigned char>(c)) || c == '_' || c == '-' || c == '.' ||
           c == ':';
}

bool validName(const std::string& name, std::size_t maxLength, const char* what,
               std::string* why) {
    if (name.empty()) {
        if (why) *why = std::string(what) + " must not be empty";
        return false;
    }
    if (name.size() > maxLength) {
        if (why)
            *why = std::string(what) + " longer than " + std::to_string(maxLength) + " characters";
        return false;
    }
    for (char c : name) {
        if (!isNameChar(c)) {
            if (why) *why = std::string(what) + " may only contain letters, digits and _ - . :";
            return false;
        }
    }
    return true;
}

ParseResult invalid(const std::string& code, const std::string& detail) {
    ParseResult r;
    r.kind = ParseResult::Kind::Invalid;
    r.error = reply::error(code, detail);
    return r;
}

}  // namespace

bool isValidResourceName(const std::string& name, std::string* why) {
    return validName(name, kMaxResourceLength, "resource name", why);
}

bool isValidClientName(const std::string& name, std::string* why) {
    return validName(name, kMaxClientNameLength, "client name", why);
}

ParseResult parseCommand(const std::string& line) {
    // Only printable ASCII (plus tab) is allowed; this rejects NUL bytes,
    // terminal escape sequences and binary garbage.
    for (char c : line) {
        const auto u = static_cast<unsigned char>(c);
        if ((u < 0x20 && c != '\t') || u >= 0x7f) {
            return invalid("BAD_REQUEST", "request contains a non-printable byte");
        }
    }

    std::istringstream in(line);
    std::vector<std::string> tokens;
    for (std::string token; in >> token;) tokens.push_back(token);
    if (tokens.empty()) return ParseResult{};  // blank line: ignored

    std::string verb = tokens[0];
    for (char& c : verb) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));

    for (const CommandSpec& spec : kCommands) {
        if (verb != spec.verb) continue;
        const int args = static_cast<int>(tokens.size()) - 1;
        if (args < spec.minArgs || args > spec.maxArgs) {
            return invalid("BAD_ARGS", std::string("usage: ") + spec.usage);
        }
        ParseResult r;
        r.kind = ParseResult::Kind::Ok;
        r.command.type = spec.type;
        if (args == 1) {
            r.command.argument = tokens[1];
            std::string why;
            const bool ok = spec.argKind == CommandSpec::ArgKind::ClientName
                                ? isValidClientName(r.command.argument, &why)
                                : isValidResourceName(r.command.argument, &why);
            if (!ok) return invalid("BAD_NAME", why);
        }
        return r;
    }
    std::string shown = tokens[0].substr(0, 32);
    return invalid("UNKNOWN_COMMAND", shown + " (try HELP)");
}

std::vector<std::string> helpLines() {
    return {
        "LOCK <resource>     acquire; replies GRANTED, or QUEUED followed later by EVENT GRANTED/ABORTED",
        "TRYLOCK <resource>  acquire only if free; replies GRANTED or ERR BUSY (never waits)",
        "UNLOCK <resource>   release a lock you own",
        "UNLOCKALL           release every lock you own",
        "CANCEL [resource]   withdraw your pending (queued) LOCK request",
        "RESUME <session>    after a server crash: reclaim the locks of your old session",
        "STATUS              show locks, owners, wait queues, wait-for graph and cycle check",
        "NAME <label>        set a display name for this session",
        "PING                connectivity check",
        "HELP                this text",
        "QUIT                close the session (your locks are released)",
        "resource names: 1-64 chars of [A-Za-z0-9_.:-]; locks are exclusive and not re-entrant",
    };
}

namespace reply {

std::string welcome(ClientId id, const std::string& session, std::uint64_t epoch) {
    return "EVENT WELCOME client=" + std::to_string(id) + " protocol=" + kVersion +
           " session=" + session + " epoch=" + std::to_string(epoch);
}
std::string resumed(const std::string& session, const std::vector<std::string>& resources) {
    std::string list;
    for (const auto& r : resources) list += (list.empty() ? "" : ",") + r;
    return "OK RESUMED session=" + session + " count=" + std::to_string(resources.size()) +
           " locks=" + (list.empty() ? "-" : list);
}
std::string granted(const std::string& r) { return "OK GRANTED " + r; }
std::string queued(const std::string& r, ClientId owner, std::size_t position) {
    return "OK QUEUED " + r + " owner=" + std::to_string(owner) +
           " position=" + std::to_string(position);
}
std::string released(const std::string& r) { return "OK RELEASED " + r; }
std::string releasedAll(const std::vector<std::string>& resources) {
    std::string list;
    for (const auto& r : resources) list += (list.empty() ? "" : ",") + r;
    return "OK RELEASED_ALL count=" + std::to_string(resources.size()) +
           " locks=" + (list.empty() ? "-" : list);
}
std::string cancelled(const std::string& r) { return "OK CANCELLED " + r; }
std::string named(const std::string& name) { return "OK NAME " + name; }
std::string pong() { return "OK PONG"; }
std::string bye() { return "OK BYE"; }
std::string error(const std::string& code, const std::string& detail) {
    return detail.empty() ? "ERR " + code : "ERR " + code + " " + detail;
}
std::string multiLine(const std::string& kind, const std::vector<std::string>& lines) {
    std::string out = "OK " + kind + " " + std::to_string(lines.size());
    for (const auto& l : lines) out += "\n" + l;
    return out;
}
std::string eventGranted(const std::string& r, long long waitedMs) {
    return "EVENT GRANTED " + r + " waited_ms=" + std::to_string(waitedMs);
}
std::string eventAborted(const std::string& r, const std::string& cycle) {
    return "EVENT ABORTED " + r + " reason=DEADLOCK cycle=" + cycle;
}
std::string eventShutdown() { return "EVENT SHUTDOWN reason=server-stopping"; }
std::string eventExpired(const std::string& r, long long heldMs) {
    return "EVENT EXPIRED " + r + " reason=HOLD_TIMEOUT held_ms=" + std::to_string(heldMs);
}
std::string eventWarning(const std::string& order, const std::string& conflict) {
    return "EVENT WARNING POTENTIAL_DEADLOCK order=" + order + " conflicts=" + conflict;
}

}  // namespace reply

}  // namespace dlm::protocol

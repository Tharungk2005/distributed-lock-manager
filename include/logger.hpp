#pragma once
// Thread-safe, timestamped logger used by the server.
//
// Usage:  LOG_INFO("Client " << id << " acquired lock " << name);
// The logger has its own mutex and is a "leaf" lock: it may be taken while
// any other lock is held, but never takes another lock itself.
//
// In async mode (used by the server) log() only appends the line to an
// in-memory queue; a background thread does the slow terminal/file I/O. The
// LockManager logs while holding its mutex, so this keeps disk/terminal
// latency out of the critical section (measured: synchronous logging to a
// slow file system raised mean LOCK latency from ~54 us to ~860 us).

#include <sstream>
#include <string>

namespace dlm {

enum class LogLevel { Debug = 0, Info = 1, Warn = 2, Error = 3 };

class Logger {
public:
    static void setLevel(LogLevel level);
    static bool parseLevel(const std::string& text, LogLevel& out);
    // Additionally append every log line to `path`. Returns false on failure.
    static bool setFile(const std::string& path);
    static bool enabled(LogLevel level);
    static void log(LogLevel level, const std::string& message);
    // Switch to a background writer thread / flush everything and stop it.
    static void startAsync();
    static void shutdown();
};

}  // namespace dlm

#define DLM_LOG(level, expr)                                   \
    do {                                                       \
        if (::dlm::Logger::enabled(level)) {                   \
            std::ostringstream dlm_log_stream_;                \
            dlm_log_stream_ << expr;                           \
            ::dlm::Logger::log(level, dlm_log_stream_.str());  \
        }                                                      \
    } while (0)

#define LOG_DEBUG(expr) DLM_LOG(::dlm::LogLevel::Debug, expr)
#define LOG_INFO(expr) DLM_LOG(::dlm::LogLevel::Info, expr)
#define LOG_WARN(expr) DLM_LOG(::dlm::LogLevel::Warn, expr)
#define LOG_ERROR(expr) DLM_LOG(::dlm::LogLevel::Error, expr)

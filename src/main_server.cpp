// lock_server: the central lock manager process.
//
//   ./bin/lock_server --port 5050
//   ./bin/lock_server --port 5050 --state-dir state     (with crash recovery)

#include <signal.h>

#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>

#include "logger.hpp"
#include "server.hpp"

namespace {

dlm::Server* g_server = nullptr;

void onSignal(int) {
    if (g_server != nullptr) g_server->requestStop();
}

void usage() {
    std::cout << "Usage: lock_server [options]\n"
                 "  --port N                  TCP port to listen on (default 5050, 0 = any free port)\n"
                 "  --bind ADDR               address to bind (default 0.0.0.0)\n"
                 "  --no-deadlock-detection   disable automatic deadlock detection/recovery\n"
                 "  --check-invariants        verify lock-table consistency after every change\n"
                 "  --hold-timeout-ms N       release a lock held longer than N ms (EVENT EXPIRED to\n"
                 "                            its owner), e.g. a booking's payment window; 0 = off\n"
                 "  --deadlock-prediction M   off | warn | prevent (default warn): learn the order in\n"
                 "                            which clients take locks and warn about (or refuse)\n"
                 "                            requests that could deadlock before it happens\n"
                 "  --max-clients N           maximum simultaneous clients (default 1000)\n"
                 "  --state-dir DIR           journal the lock table to DIR so a crashed server can\n"
                 "                            be restarted without losing locks (crash recovery)\n"
                 "  --fsync                   fdatasync() every journal record (survives power loss,\n"
                 "                            slower); without it the journal survives process crashes\n"
                 "  --recovery-grace-ms N     after a crash, how long recovered locks wait for their\n"
                 "                            owners to RESUME before being released (default 10000)\n"
                 "  --log-level L             debug | info | warn | error (default info)\n"
                 "  --log-file PATH           also append the log to PATH\n"
                 "  --help                    show this help\n";
}

bool parsePort(const char* text, std::uint16_t& out) {
    char* end = nullptr;
    const long value = std::strtol(text, &end, 10);
    if (end == text || *end != '\0' || value < 0 || value > 65535) return false;
    out = static_cast<std::uint16_t>(value);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    dlm::ServerOptions options;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto needValue = [&](const char* name) -> const char* {
            if (i + 1 >= argc) {
                std::cerr << "error: " << name << " needs a value\n";
                std::exit(2);
            }
            return argv[++i];
        };
        if (arg == "--port") {
            if (!parsePort(needValue("--port"), options.port)) {
                std::cerr << "error: invalid port\n";
                return 2;
            }
        } else if (arg == "--bind") {
            options.bindAddress = needValue("--bind");
        } else if (arg == "--no-deadlock-detection") {
            options.deadlockDetection = false;
        } else if (arg == "--hold-timeout-ms") {
            options.holdTimeoutMs = std::strtoll(needValue("--hold-timeout-ms"), nullptr, 10);
            if (options.holdTimeoutMs < 0) options.holdTimeoutMs = 0;
        } else if (arg == "--deadlock-prediction") {
            const std::string mode = needValue("--deadlock-prediction");
            if (mode == "off") options.prediction = dlm::PredictionMode::Off;
            else if (mode == "warn") options.prediction = dlm::PredictionMode::Warn;
            else if (mode == "prevent") options.prediction = dlm::PredictionMode::Prevent;
            else {
                std::cerr << "error: --deadlock-prediction must be off, warn or prevent\n";
                return 2;
            }
        } else if (arg == "--check-invariants") {
            options.checkInvariants = true;
        } else if (arg == "--max-clients") {
            options.maxClients = std::strtoul(needValue("--max-clients"), nullptr, 10);
            if (options.maxClients == 0) options.maxClients = 1;
        } else if (arg == "--state-dir") {
            options.stateDir = needValue("--state-dir");
        } else if (arg == "--fsync") {
            options.syncJournal = true;
        } else if (arg == "--recovery-grace-ms") {
            options.recoveryGraceMs = std::strtoll(needValue("--recovery-grace-ms"), nullptr, 10);
            if (options.recoveryGraceMs < 0) options.recoveryGraceMs = 0;
        } else if (arg == "--log-level") {
            dlm::LogLevel level;
            if (!dlm::Logger::parseLevel(needValue("--log-level"), level)) {
                std::cerr << "error: log level must be debug, info, warn or error\n";
                return 2;
            }
            dlm::Logger::setLevel(level);
        } else if (arg == "--log-file") {
            const char* path = needValue("--log-file");
            if (!dlm::Logger::setFile(path)) {
                std::cerr << "error: cannot open log file " << path << "\n";
                return 2;
            }
        } else if (arg == "--help" || arg == "-h") {
            usage();
            return 0;
        } else {
            std::cerr << "error: unknown option " << arg << "\n";
            usage();
            return 2;
        }
    }

    dlm::Logger::startAsync();
    dlm::Server server(options);
    std::string error;
    if (!server.start(error)) {
        dlm::Logger::shutdown();
        std::cerr << "error: " << error << "\n"
                  << "hint: is another lock_server already using this port or state directory? "
                     "Try another --port / --state-dir or stop the old process.\n";
        return 1;
    }

    // Ctrl+C / kill -TERM => graceful shutdown. SIGPIPE is ignored because a
    // write to a crashed client must return an error, not kill the server.
    g_server = &server;
    struct sigaction sa;
    std::memset(&sa, 0, sizeof sa);
    sa.sa_handler = onSignal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);
    signal(SIGPIPE, SIG_IGN);

    server.run();
    g_server = nullptr;
    dlm::Logger::shutdown();  // flush every queued log line before exiting
    return 0;
}

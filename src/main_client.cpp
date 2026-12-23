// lock_client: interactive command-line client.
//
//   ./bin/lock_client --host 127.0.0.1 --port 5050 --name A
//
// Commands are read from stdin, so the client works both interactively and
// with piped input (used by scripts/demo.sh).

#include <signal.h>

#include <cstdlib>
#include <iostream>
#include <string>

#include "client.hpp"
#include "protocol.hpp"

namespace {

void usage() {
    std::cout << "Usage: lock_client [--host H] [--port N] [--name LABEL] [--timeout MS] [--reconnect]\n"
                 "  --host H       server address (default 127.0.0.1)\n"
                 "  --port N       server port (default 5050)\n"
                 "  --name LABEL   display name shown in the server log (e.g. A)\n"
                 "  --timeout MS   reply timeout in milliseconds (default 10000)\n"
                 "  --reconnect    if the server crashes, reconnect and RESUME the session so a\n"
                 "                 server restarted with --state-dir gives the locks back\n"
                 "  --reconnect-timeout MS   how long to keep trying (default 30000)\n"
                 "Commands: LOCK r, TRYLOCK r, UNLOCK r, UNLOCKALL, CANCEL, RESUME s, STATUS, PING, HELP,\n"
                 "          WAIT [ms], SLEEP ms, QUIT\n";
}

}  // namespace

int main(int argc, char** argv) {
    dlm::ClientOptions options;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto value = [&]() -> std::string {
            if (i + 1 >= argc) {
                std::cerr << "error: " << arg << " needs a value\n";
                std::exit(2);
            }
            return argv[++i];
        };
        if (arg == "--host") {
            options.host = value();
        } else if (arg == "--port") {
            const long port = std::strtol(value().c_str(), nullptr, 10);
            if (port <= 0 || port > 65535) {
                std::cerr << "error: invalid port\n";
                return 2;
            }
            options.port = static_cast<std::uint16_t>(port);
        } else if (arg == "--name") {
            options.name = value();
            std::string why;
            if (!dlm::protocol::isValidClientName(options.name, &why)) {
                std::cerr << "error: " << why << "\n";
                return 2;
            }
        } else if (arg == "--timeout") {
            options.responseTimeoutMs = std::atoi(value().c_str());
        } else if (arg == "--reconnect") {
            options.reconnect = true;
        } else if (arg == "--reconnect-timeout") {
            options.reconnectTimeoutMs = std::atoi(value().c_str());
        } else if (arg == "--help" || arg == "-h") {
            usage();
            return 0;
        } else {
            std::cerr << "error: unknown option " << arg << "\n";
            usage();
            return 2;
        }
    }
    signal(SIGPIPE, SIG_IGN);
    dlm::LockClient client(options);
    return client.run(std::cin);
}

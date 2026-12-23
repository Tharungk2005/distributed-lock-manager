// lock_bench: load generator that measures real request latency against a
// running lock_server. Each simulated client is a thread with its OWN TCP
// connection (so the server sees N independent sessions).
//
//   ./bin/lock_bench --port 5050 --mode uncontended --clients 4 --ops 1000
//
// Modes (latency = time from sending the request until the reply/event that
// completes it arrives, measured with std::chrono::steady_clock):
//   ping        PING -> OK PONG                 (network + server round trip)
//   uncontended each client locks its own resource: LOCK -> OK GRANTED
//   contended   all clients fight for ONE resource: LOCK -> GRANTED, which
//               includes time spent waiting in the queue
//   deadlock    two connections create an A/B deadlock over and over; latency
//               = victim's LOCK until its EVENT ABORTED (detection + recovery)
//
// Prints one CSV summary row per metric to stdout; --raw FILE appends every
// individual sample. wall_s starts when all clients are connected (TCP
// connection setup is excluded); throughput = completed requests / wall_s,
// where one request is a full LOCK+UNLOCK cycle in the lock modes.

#include <signal.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <mutex>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "net.hpp"

namespace {

using Clock = std::chrono::steady_clock;

double micros(Clock::time_point a, Clock::time_point b) {
    return std::chrono::duration<double, std::micro>(b - a).count();
}

bool startsWith(const std::string& s, const std::string& p) { return s.compare(0, p.size(), p) == 0; }

// Synchronous connection: send a line, read lines back.
class Conn {
public:
    Conn(const std::string& host, std::uint16_t port) : reader_(64 * 1024) {
        std::string err;
        fd_ = dlm::net::connectTo(host, port, err);
        if (fd_ < 0) throw std::runtime_error("connect: " + err);
        const std::string welcome = readLine();
        if (!startsWith(welcome, "EVENT WELCOME")) throw std::runtime_error("no welcome: " + welcome);
    }
    ~Conn() {
        if (fd_ >= 0) {
            dlm::net::sendLine(fd_, "QUIT");
            ::close(fd_);
        }
    }
    void send(const std::string& line) {
        if (!dlm::net::sendLine(fd_, line)) throw std::runtime_error("send failed");
    }
    std::string readLine() {
        std::string line;
        do {  // deadlock-prediction warnings are informational: skip them
            if (reader_.readLine(fd_, line) != dlm::net::LineReader::Status::Line)
                throw std::runtime_error("connection closed");
        } while (startsWith(line, "EVENT WARNING"));
        return line;
    }
    std::string expect(const std::string& prefix) {
        const std::string line = readLine();
        if (!startsWith(line, prefix))
            throw std::runtime_error("expected '" + prefix + "' got '" + line + "'");
        return line;
    }

private:
    int fd_ = -1;
    dlm::net::LineReader reader_;
};

struct Options {
    std::string host = "127.0.0.1";
    std::uint16_t port = 5050;
    std::string mode = "uncontended";
    int clients = 1;
    int ops = 1000;
    std::string rawFile;
    bool header = false;
};

struct ThreadResult {
    std::vector<double> primary;    // acquire / ping / deadlock latency
    std::vector<double> secondary;  // release latency (lock modes)
    long errors = 0;
    std::string firstError;
};

// Simple start barrier so all clients begin at the same moment.
class StartGate {
public:
    explicit StartGate(int n) : waiting_(n) {}
    void arriveAndWait() {
        std::unique_lock<std::mutex> lock(mu_);
        if (--waiting_ == 0) {
            openedAt_ = Clock::now();  // measurement starts when everyone is connected
            cv_.notify_all();
        }
        cv_.wait(lock, [&] { return waiting_ <= 0; });
    }
    Clock::time_point openedAt() {
        std::lock_guard<std::mutex> lock(mu_);
        return openedAt_;
    }

private:
    Clock::time_point openedAt_;
    std::mutex mu_;
    std::condition_variable cv_;
    int waiting_;
};

void runClient(const Options& o, int index, StartGate& gate, ThreadResult& out) {
    std::unique_ptr<Conn> c;
    try {
        c = std::make_unique<Conn>(o.host, o.port);
    } catch (const std::exception& e) {
        out.errors++;
        out.firstError = e.what();
        gate.arriveAndWait();
        return;
    }
    const std::string resource =
        o.mode == "contended" ? "bench_shared" : "bench_" + std::to_string(index);
    out.primary.reserve(o.ops);
    out.secondary.reserve(o.ops);
    gate.arriveAndWait();
    for (int i = 0; i < o.ops; ++i) {
        try {
            if (o.mode == "ping") {
                const auto t0 = Clock::now();
                c->send("PING");
                c->expect("OK PONG");
                out.primary.push_back(micros(t0, Clock::now()));
                continue;
            }
            const auto t0 = Clock::now();
            c->send("LOCK " + resource);
            std::string r = c->readLine();
            if (startsWith(r, "OK QUEUED")) r = c->expect("EVENT GRANTED");
            else if (!startsWith(r, "OK GRANTED")) throw std::runtime_error("LOCK reply: " + r);
            const auto t1 = Clock::now();
            c->send("UNLOCK " + resource);
            c->expect("OK RELEASED");
            const auto t2 = Clock::now();
            out.primary.push_back(micros(t0, t1));
            out.secondary.push_back(micros(t1, t2));
        } catch (const std::exception& e) {
            out.errors++;
            if (out.firstError.empty()) out.firstError = e.what();
            return;  // connection state unknown: stop this client
        }
    }
}

// Two sessions in one thread repeatedly building the classic deadlock.
void runDeadlock(const Options& o, ThreadResult& out, Clock::time_point& start) {
    Conn a(o.host, o.port), b(o.host, o.port);
    start = Clock::now();
    for (int i = 0; i < o.ops; ++i) {
        try {
            a.send("LOCK dl_X"); a.expect("OK GRANTED");
            b.send("LOCK dl_Y"); b.expect("OK GRANTED");
            a.send("LOCK dl_Y"); a.expect("OK QUEUED");
            const auto t0 = Clock::now();
            b.send("LOCK dl_X");               // closes the cycle B -> A -> B
            b.expect("OK QUEUED");
            b.expect("EVENT ABORTED dl_X");    // B is the youngest request => victim
            out.primary.push_back(micros(t0, Clock::now()));
            b.send("UNLOCK dl_Y"); b.expect("OK RELEASED");
            a.expect("EVENT GRANTED dl_Y");
            a.send("UNLOCKALL"); a.expect("OK RELEASED_ALL count=2");
        } catch (const std::exception& e) {
            out.errors++;
            if (out.firstError.empty()) out.firstError = e.what();
            return;
        }
    }
}

double percentile(const std::vector<double>& sorted, double q) {
    if (sorted.empty()) return 0;
    // nearest-rank method
    std::size_t rank = static_cast<std::size_t>(std::ceil(q * sorted.size()));
    if (rank == 0) rank = 1;
    return sorted[std::min(rank, sorted.size()) - 1];
}

void printRow(const Options& o, const std::string& metric, std::vector<double> v, long errors,
              double wallSeconds) {
    std::sort(v.begin(), v.end());
    const double mean = v.empty() ? 0 : std::accumulate(v.begin(), v.end(), 0.0) / v.size();
    const double throughput = wallSeconds > 0 ? v.size() / wallSeconds : 0;
    std::printf("%s,%d,%s,%zu,%ld,%.4f,%.1f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f\n", o.mode.c_str(),
                o.clients, metric.c_str(), v.size(), errors, wallSeconds, throughput, mean,
                percentile(v, 0.50), percentile(v, 0.95), percentile(v, 0.99),
                v.empty() ? 0 : v.front(), v.empty() ? 0 : v.back());
}

}  // namespace

int main(int argc, char** argv) {
    signal(SIGPIPE, SIG_IGN);
    Options o;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) { std::cerr << a << " needs a value\n"; std::exit(2); }
            return argv[++i];
        };
        if (a == "--host") o.host = next();
        else if (a == "--port") o.port = static_cast<std::uint16_t>(std::stoi(next()));
        else if (a == "--mode") o.mode = next();
        else if (a == "--clients") o.clients = std::stoi(next());
        else if (a == "--ops") o.ops = std::stoi(next());
        else if (a == "--raw") o.rawFile = next();
        else if (a == "--header") o.header = true;
        else {
            std::cerr << "usage: lock_bench [--host H] [--port N] --mode ping|uncontended|contended|deadlock"
                         " [--clients N] [--ops N] [--raw FILE] [--header]\n";
            return 2;
        }
    }
    if (o.mode != "ping" && o.mode != "uncontended" && o.mode != "contended" && o.mode != "deadlock") {
        std::cerr << "unknown mode " << o.mode << "\n";
        return 2;
    }
    if (o.mode == "deadlock") o.clients = 2;
    if (o.header)
        std::printf("mode,clients,metric,samples,errors,wall_s,throughput_ops_s,mean_us,median_us,"
                    "p95_us,p99_us,min_us,max_us\n");

    std::vector<ThreadResult> results;
    auto start = Clock::now();
    if (o.mode == "deadlock") {
        results.resize(1);
        try {
            runDeadlock(o, results[0], start);
        } catch (const std::exception& e) {
            results[0].errors++;
            results[0].firstError = e.what();
        }
    } else {
        results.resize(o.clients);
        StartGate gate(o.clients);
        std::vector<std::thread> threads;
        for (int i = 0; i < o.clients; ++i)
            threads.emplace_back(runClient, std::cref(o), i, std::ref(gate), std::ref(results[i]));
        for (auto& t : threads) t.join();
        start = gate.openedAt();
    }
    const double wall = std::chrono::duration<double>(Clock::now() - start).count();

    std::vector<double> primary, secondary;
    long errors = 0;
    for (const auto& r : results) {
        primary.insert(primary.end(), r.primary.begin(), r.primary.end());
        secondary.insert(secondary.end(), r.secondary.begin(), r.secondary.end());
        errors += r.errors;
        if (!r.firstError.empty()) std::cerr << "client error: " << r.firstError << "\n";
    }
    const std::string primaryName =
        o.mode == "ping" ? "ping_rtt" : o.mode == "deadlock" ? "deadlock_resolution" : "acquire";
    printRow(o, primaryName, primary, errors, wall);
    if (!secondary.empty()) printRow(o, "release", secondary, errors, wall);

    if (!o.rawFile.empty()) {
        std::ofstream raw(o.rawFile, std::ios::app);
        for (std::size_t c = 0; c < results.size(); ++c)
            for (std::size_t k = 0; k < results[c].primary.size(); ++k)
                raw << o.mode << ',' << o.clients << ',' << c << ',' << k << ',' << primaryName
                    << ',' << results[c].primary[k] << '\n';
    }
    return errors == 0 ? 0 : 1;
}

#include "logger.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <ctime>
#include <deque>
#include <fstream>
#include <mutex>
#include <thread>

namespace dlm {

namespace {

std::mutex g_mutex;  // protects everything below
std::condition_variable g_cv;
std::deque<std::string> g_queue;  // lines waiting for the writer thread
std::thread g_writer;
bool g_async = false;
bool g_stop = false;
std::ofstream g_file;
std::atomic<int> g_level{static_cast<int>(LogLevel::Info)};

const char* levelName(LogLevel level) {
    switch (level) {
        case LogLevel::Debug: return "DEBUG";
        case LogLevel::Info: return "INFO";
        case LogLevel::Warn: return "WARN";
        case LogLevel::Error: return "ERROR";
    }
    return "?";
}

std::string timestamp() {
    using namespace std::chrono;
    const auto now = system_clock::now();
    const std::time_t seconds = system_clock::to_time_t(now);
    const long long millis =
        duration_cast<milliseconds>(now.time_since_epoch()).count() % 1000;
    std::tm local{};
    localtime_r(&seconds, &local);
    char text[32];
    std::strftime(text, sizeof text, "%Y-%m-%d %H:%M:%S", &local);
    char result[48];
    std::snprintf(result, sizeof result, "%s.%03lld", text, millis);
    return result;
}

void writeOut(const std::string& text) {
    std::fputs(text.c_str(), stdout);
    std::fflush(stdout);
    if (g_file.is_open()) {
        g_file << text;
        g_file.flush();
    }
}

// Background thread: writes queued lines in batches, outside g_mutex.
void writerLoop() {
    std::unique_lock<std::mutex> lock(g_mutex);
    for (;;) {
        g_cv.wait(lock, [] { return !g_queue.empty() || g_stop; });
        if (g_queue.empty()) return;  // g_stop and fully drained
        std::string batch;
        for (const std::string& line : g_queue) batch += line;
        g_queue.clear();
        lock.unlock();
        writeOut(batch);  // only this thread writes while async mode is on
        lock.lock();
    }
}

}  // namespace

void Logger::setLevel(LogLevel level) { g_level = static_cast<int>(level); }

bool Logger::parseLevel(const std::string& text, LogLevel& out) {
    if (text == "debug") out = LogLevel::Debug;
    else if (text == "info") out = LogLevel::Info;
    else if (text == "warn") out = LogLevel::Warn;
    else if (text == "error") out = LogLevel::Error;
    else return false;
    return true;
}

bool Logger::setFile(const std::string& path) {
    std::lock_guard<std::mutex> guard(g_mutex);
    g_file.open(path, std::ios::app);
    return g_file.is_open();
}

bool Logger::enabled(LogLevel level) { return static_cast<int>(level) >= g_level.load(); }

void Logger::startAsync() {
    std::lock_guard<std::mutex> guard(g_mutex);
    if (g_async) return;
    g_async = true;
    g_stop = false;
    g_writer = std::thread(writerLoop);
}

void Logger::shutdown() {
    {
        std::lock_guard<std::mutex> guard(g_mutex);
        if (!g_async) return;
        g_stop = true;
    }
    g_cv.notify_all();
    g_writer.join();
    std::lock_guard<std::mutex> guard(g_mutex);
    g_async = false;
}

void Logger::log(LogLevel level, const std::string& message) {
    // The timestamp is taken now, so it is accurate even if writing is delayed.
    std::string line = timestamp() + " [" + levelName(level) + "] " + message + "\n";
    std::lock_guard<std::mutex> guard(g_mutex);
    if (g_async) {
        g_queue.push_back(std::move(line));  // O(1), no I/O
        g_cv.notify_one();
    } else {
        writeOut(line);
    }
}

}  // namespace dlm

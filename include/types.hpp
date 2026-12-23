#pragma once
// Basic types shared by every module of the lock manager.

#include <cstdint>

namespace dlm {

// Every TCP connection (client session) gets a unique, never-reused id.
using ClientId = std::uint64_t;

// "No owner" marker for a lock.
constexpr ClientId kNoClient = 0;

}  // namespace dlm

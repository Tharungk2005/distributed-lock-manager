#pragma once
// Wait-for graph used for deadlock detection.
//
// Nodes are client sessions. An edge  A -> B  (labelled with a resource R)
// means "client A is blocked waiting for lock R, which client B holds".
// A deadlock exists exactly when this graph contains a cycle.
//
// The LockManager builds a fresh graph from its lock table every time it runs
// detection, so the graph always reflects the real lock state.

#include <cstddef>
#include <map>
#include <string>
#include <vector>

#include "types.hpp"

namespace dlm {

struct WaitEdge {
    ClientId from;         // the waiting client
    ClientId to;           // the client that owns the lock
    std::string resource;  // the lock `from` is waiting for
};

class WaitForGraph {
public:
    void addEdge(ClientId from, ClientId to, const std::string& resource);

    const std::vector<WaitEdge>& edges() const { return edges_; }
    std::size_t nodeCount() const;
    bool empty() const { return edges_.empty(); }

    // Depth-first search with three colours (white = unvisited,
    // gray = on the current DFS path, black = finished). Reaching a gray node
    // means we followed a back edge, i.e. found a cycle.
    //
    // Returns one cycle as edges e0, e1, ..., ek with e[i].to == e[i+1].from
    // and ek.to == e0.from, or an empty vector if the graph is acyclic.
    // Time complexity O(V + E). Traversal order is deterministic.
    std::vector<WaitEdge> findCycle() const;

private:
    enum class Color { White = 0, Gray, Black };

    bool dfs(ClientId node, std::map<ClientId, Color>& color,
             std::vector<WaitEdge>& path, std::vector<WaitEdge>& cycle) const;

    std::map<ClientId, std::vector<WaitEdge>> adjacency_;  // ordered => deterministic
    std::vector<WaitEdge> edges_;
};

}  // namespace dlm

#include "wait_for_graph.hpp"

#include <set>

namespace dlm {

void WaitForGraph::addEdge(ClientId from, ClientId to, const std::string& resource) {
    WaitEdge edge{from, to, resource};
    adjacency_[from].push_back(edge);
    edges_.push_back(std::move(edge));
}

std::size_t WaitForGraph::nodeCount() const {
    std::set<ClientId> nodes;
    for (const WaitEdge& e : edges_) {
        nodes.insert(e.from);
        nodes.insert(e.to);
    }
    return nodes.size();
}

std::vector<WaitEdge> WaitForGraph::findCycle() const {
    std::map<ClientId, Color> color;  // a missing entry means White
    std::vector<WaitEdge> path;       // edges along the current DFS path
    std::vector<WaitEdge> cycle;
    // Start a DFS from every node that has not been visited yet, so cycles in
    // any connected component are found.
    for (const auto& entry : adjacency_) {
        if (color[entry.first] == Color::White && dfs(entry.first, color, path, cycle)) {
            return cycle;
        }
    }
    return {};
}

bool WaitForGraph::dfs(ClientId node, std::map<ClientId, Color>& color,
                       std::vector<WaitEdge>& path, std::vector<WaitEdge>& cycle) const {
    color[node] = Color::Gray;  // node is now on the current DFS path
    const auto it = adjacency_.find(node);
    if (it != adjacency_.end()) {
        for (const WaitEdge& edge : it->second) {
            const Color next = color[edge.to];
            if (next == Color::Gray) {
                // Back edge: edge.to is already on the DFS path, so the path
                // from edge.to to `node` plus this edge forms a cycle.
                std::size_t start = path.size();  // self-loop if not found
                for (std::size_t i = 0; i < path.size(); ++i) {
                    if (path[i].from == edge.to) {
                        start = i;
                        break;
                    }
                }
                cycle.assign(path.begin() + static_cast<std::ptrdiff_t>(start), path.end());
                cycle.push_back(edge);
                return true;
            }
            if (next == Color::White) {
                path.push_back(edge);
                if (dfs(edge.to, color, path, cycle)) return true;
                path.pop_back();
            }
            // Black: fully explored earlier and known to lead to no cycle.
        }
    }
    color[node] = Color::Black;
    return false;
}

}  // namespace dlm

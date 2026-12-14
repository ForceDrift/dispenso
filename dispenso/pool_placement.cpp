/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <dispenso/detail/adapt_topology.h>
#include <dispenso/detail/private/thread_pool_internal.h>

#if defined(__linux__)
#include <sched.h>
#include <unistd.h>
#endif // __linux__

// Pool threads are bound to the NUMA nodes the process may run on, each thread to the CPUs of one
// node (free to move within it). A pool of up to 8 threads stays on its creator's node, beside the
// thread that feeds it and the data that thread touched (spread over both sockets of a two-socket
// Xeon, such pools ran queue-fed work 1.4-2x slower); a larger one spreads over the nodes, which
// gives memory-bound loops over data the pool touches the bandwidth of every node (13-37% faster at
// 32-64 threads than filling one node first). Left alone, Linux starts new threads near their
// creator and moves the excess to other nodes only over most of a second; until then threads pile
// up on shared CPUs, and a job's caller waits up to a scheduler tick for a participant that is
// runnable but not running. Define DISPENSO_POOL_NUMA_SPREAD=0 to leave placement to the OS.
#if !defined(DISPENSO_POOL_NUMA_SPREAD)
#define DISPENSO_POOL_NUMA_SPREAD 1
#endif // DISPENSO_POOL_NUMA_SPREAD

namespace dispenso {
namespace detail {
namespace {
// Pools of at most this many threads stay on their creator's node when it has room for them and
// the creator; larger pools spread over the nodes.
constexpr size_t kCompactPoolThreads = 8;
} // namespace

// The CPUs of each NUMA node the process may run on (its affinity mask, so taskset and cgroup
// limits hold), one set per node that has any, the creating thread's node first. Empty when that is
// one node or fewer, or where binding is not supported, so threads stay where the OS puts them. The
// mask is the process's, not the creating thread's, so a pool created from another pool's (bound)
// thread can still use every node.
std::shared_ptr<const NodeSets> processNodeSets() {
  auto sets = std::make_shared<NodeSets>();
#if DISPENSO_POOL_NUMA_SPREAD && defined(__linux__)
  const int32_t nodes = dispenso::CpuSet::totalNumaNodes();
  if (nodes < 2) {
    return sets;
  }
  cpu_set_t allowed;
  CPU_ZERO(&allowed);
  if (sched_getaffinity(getpid(), sizeof(allowed), &allowed) != 0) {
    return sets;
  }
  const int32_t home = dispenso::CpuSet::currentNumaNode();
  for (int32_t i = 0; i < nodes; ++i) {
    // The creator's node first, then the others in order.
    const int32_t node = home >= 0 && home < nodes ? (home + i) % nodes : i;
    const dispenso::CpuSet& nodeSet = dispenso::CpuSet::node(node);
    dispenso::CpuSet set;
    for (int32_t c = 0; c < CPU_SETSIZE; ++c) {
      if (CPU_ISSET(c, &allowed) && nodeSet.contains(c)) {
        set.add(c);
      }
    }
    if (set.count() > 0) {
      sets->sets.push_back(set);
      sets->nodes.push_back(node);
    }
  }
  if (sets->sets.size() < 2) {
    sets->sets.clear();
    sets->nodes.clear();
  }
#endif // DISPENSO_POOL_NUMA_SPREAD && __linux__
  return sets;
}

// Binds pool thread `ring` of `n` to its node. A small pool (see kCompactPoolThreads) takes the
// creator's node; a larger one spreads in contiguous blocks of threads sized by each node's CPUs,
// so a wake group (consecutive threads) shares a node.
// The index in `nodeSets.sets` of the node pool thread `ring` of `n` is bound to; requires a
// non-empty set list.
static size_t nodeIndexOfRing(const NodeSets& nodeSets, size_t ring, size_t n) {
  const auto& sets = nodeSets.sets;
  if (n <= kCompactPoolThreads && n < static_cast<size_t>(sets.front().count())) {
    return 0;
  }
  size_t total = 0;
  for (const auto& set : sets) {
    total += static_cast<size_t>(set.count());
  }
  size_t cumulative = 0;
  for (size_t i = 0; i < sets.size(); ++i) {
    cumulative += static_cast<size_t>(sets[i].count());
    if (ring < n * cumulative / total) {
      return i;
    }
  }
  return sets.size() - 1;
}

void bindToNode(const NodeSets& nodeSets, size_t ring, size_t n) {
  if (nodeSets.sets.empty() || n == 0) {
    return;
  }
  nodeSets.sets[nodeIndexOfRing(nodeSets, ring, n)].bindCurrentThread();
}

// Tells the wake state which node each wake group's threads are bound to (a group's first thread's
// node), so wakes try the waker's node first.
void setWakeNodes(PoolWakeState& ws, const NodeSets& nodeSets, size_t n) {
  if (nodeSets.sets.empty() || n == 0) {
    return;
  }
  std::vector<int32_t> groupNodes;
  for (int32_t g = 0; g < ws.numGroups(); ++g) {
    const size_t ring = static_cast<size_t>(g) * static_cast<size_t>(ws.groupSize());
    groupNodes.push_back(nodeSets.nodes[nodeIndexOfRing(nodeSets, ring, n)]);
  }
  ws.setGroupNodes(groupNodes);
}

// The machine's topology is read once per process (from sysfs on Linux: about 850 file reads and
// 8-15 ms on a two-socket 112-thread Xeon). The first pool's first thread reads it while the
// constructor starts the other threads, and the constructor then waits for the read, so that a
// constructed pool is ready: a 111-thread pool constructs in 20 ms (15 ms without the read, 30 ms
// reading it before starting the threads). Left to the first thread alone, the read delayed the
// first task by that much when the thread was the pool's only one (12 ms on 2 CPUs,
// TimedTaskTest.RunDetach).
void readTopologyOnFirstThread(int32_t ringIdx) {
  if (ringIdx == 0) {
    (void)adaptTopology();
  }
}

} // namespace detail
} // namespace dispenso

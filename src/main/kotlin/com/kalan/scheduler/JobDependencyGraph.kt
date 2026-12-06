package com.kalan.scheduler

import java.util.TreeSet
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.locks.ReentrantReadWriteLock

/**
 * A thread-safe directed graph of job dependencies.
 *
 * An edge from [from] to [to] means that [from] depends on [to]. The graph
 * keeps both outgoing dependency edges and incoming dependent edges so that
 * traversal and lookup in either direction remain efficient.
 */
class JobDependencyGraph {
    private val dependencies = ConcurrentHashMap<String, MutableSet<String>>()
    private val dependents = ConcurrentHashMap<String, MutableSet<String>>()
    private val lock = ReentrantReadWriteLock()

    private inline fun <T> withReadLock(block: () -> T): T {
        val readLock = lock.readLock()
        readLock.lock()
        try {
            return block()
        } finally {
            readLock.unlock()
        }
    }

    private inline fun <T> withWriteLock(block: () -> T): T {
        val writeLock = lock.writeLock()
        writeLock.lock()
        try {
            return block()
        } finally {
            writeLock.unlock()
        }
    }

    private fun ensureNodeLocked(node: String) {
        dependencies.computeIfAbsent(node) { ConcurrentHashMap.newKeySet() }
        dependents.computeIfAbsent(node) { ConcurrentHashMap.newKeySet() }
    }

    /**
     * Ensures that [node] exists in the graph, even when it has no edges.
     * Returns true when the node was newly created.
     */
    fun addNode(node: String): Boolean = withWriteLock {
        val existed = dependencies.containsKey(node) && dependents.containsKey(node)
        ensureNodeLocked(node)
        !existed
    }

    /**
     * Returns true when [node] is present in the graph.
     */
    fun hasNode(node: String): Boolean = withReadLock {
        dependencies.containsKey(node) || dependents.containsKey(node)
    }

    fun containsNode(node: String): Boolean = hasNode(node)

    /**
     * Adds a dependency edge from [jobId] to [dependsOnId]. Duplicate edges
     * are ignored. Returns true when a new edge was added.
     */
    fun addDependency(jobId: String, dependsOnId: String): Boolean = withWriteLock {
        ensureNodeLocked(jobId)
        ensureNodeLocked(dependsOnId)
        val added = dependencies[jobId]!!.add(dependsOnId)
        if (added) {
            dependents[dependsOnId]!!.add(jobId)
        }
        added
    }

    fun addEdge(from: String, to: String): Boolean = addDependency(from, to)

    /**
     * Removes a dependency edge from [jobId] to [dependsOnId]. Returns true
     * when an edge was removed.
     */
    fun removeDependency(jobId: String, dependsOnId: String): Boolean = withWriteLock {
        val removed = dependencies[jobId]?.remove(dependsOnId) == true
        if (removed) {
            dependents[dependsOnId]?.remove(jobId)
        }
        removed
    }

    fun removeEdge(from: String, to: String): Boolean = removeDependency(from, to)

    /**
     * Returns the direct dependencies of [jobId].
     */
    fun getDependencies(jobId: String): Set<String> = withReadLock {
        dependencies[jobId]?.toSortedSet() ?: emptySet()
    }

    fun getOutgoing(jobId: String): Set<String> = getDependencies(jobId)

    /**
     * Returns the direct dependents of [jobId].
     */
    fun getDependents(jobId: String): Set<String> = withReadLock {
        dependents[jobId]?.toSortedSet() ?: emptySet()
    }

    fun getIncoming(jobId: String): Set<String> = getDependents(jobId)

    /**
     * Returns all nodes currently known to the graph.
     */
    fun getAllNodes(): Set<String> = withReadLock {
        val nodes = TreeSet<String>()
        nodes.addAll(dependencies.keys)
        nodes.addAll(dependents.keys)
        nodes
    }

    fun getNodes(): Set<String> = getAllNodes()

    /**
     * Returns the number of directed edges in the graph.
     */
    fun getEdgeCount(): Int = withReadLock {
        dependencies.values.sumOf { it.size }
    }

    /**
     * Returns all directed edges as pairs of (dependent, dependency).
     */
    fun getEdges(): Set<Pair<String, String>> = withReadLock {
        val edges = mutableSetOf<Pair<String, String>>()
        dependencies.forEach { (from, tos) ->
            tos.forEach { to -> edges.add(from to to) }
        }
        edges
    }

    /**
     * Returns true when adding an edge from [from] to [to] would create a cycle.
     */
    fun wouldCreateCycle(from: String, to: String): Boolean = withReadLock {
        if (from == to) return@withReadLock true
        val visited = mutableSetOf<String>()
        val stack = ArrayDeque<String>()
        stack.add(to)
        while (stack.isNotEmpty()) {
            val node = stack.removeLast()
            if (node == from) return@withReadLock true
            if (!visited.add(node)) continue
            dependencies[node]?.forEach { dependency ->
                if (dependency !in visited) stack.add(dependency)
            }
        }
        false
    }

    fun createsCycle(from: String, to: String): Boolean = wouldCreateCycle(from, to)

    /**
     * Returns true when the graph currently contains at least one cycle.
     */
    fun hasCycle(): Boolean = withReadLock {
        getAllNodes().isNotEmpty() && getTopologicalOrder() == null
    }

    fun isAcyclic(): Boolean = !hasCycle()

    /**
     * Returns a topological ordering of all nodes, or null when the graph
     * contains a cycle. Dependencies are emitted before their dependents.
     */
    fun getTopologicalOrder(): List<String>? = withReadLock {
        val nodes = getAllNodes()
        if (nodes.isEmpty()) return@withReadLock emptyList()

        val depsOf = LinkedHashMap<String, Set<String>>()
        for (node in nodes) {
            depsOf[node] = getDependencies(node).filter { it in nodes }.toSet()
        }
        val dependentsOf = nodes.associateWith { mutableSetOf<String>() }.toMutableMap()
        for (node in nodes) {
            for (dependency in depsOf[node]!!) {
                dependentsOf[dependency]?.add(node)
            }
        }

        val inDegree = nodes.associateWith { depsOf[it]!!.size }.toMutableMap()
        val queue = ArrayDeque(nodes.filter { inDegree[it] == 0 }.sorted())
        val result = mutableListOf<String>()
        while (queue.isNotEmpty()) {
            val node = queue.removeFirst()
            result.add(node)
            for (dependent in dependentsOf[node]?.sorted() ?: emptyList()) {
                inDegree[dependent] = inDegree[dependent]!! - 1
                if (inDegree[dependent] == 0) queue.add(dependent)
            }
        }
        if (result.size == nodes.size) result else null
    }

    /**
     * Removes a node and all edges connected to it.
     */
    fun removeJob(node: String) = withWriteLock {
        val outgoing = dependencies.remove(node) ?: emptySet()
        outgoing.forEach { dependents[it]?.remove(node) }

        val incoming = dependents.remove(node) ?: emptySet()
        incoming.forEach { dependencies[it]?.remove(node) }
    }

    fun removeNode(node: String) = removeJob(node)

    /**
     * Removes every node and edge from the graph.
     */
    fun clear() = withWriteLock {
        dependencies.clear()
        dependents.clear()
    }

    /**
     * Returns true when [from] has a direct edge to [to].
     */
    fun hasEdge(from: String, to: String): Boolean = getDependencies(from).contains(to)

    /**
     * Returns the number of outgoing dependency edges for [node].
     */
    fun outDegree(node: String): Int = getDependencies(node).size

    /**
     * Returns the number of incoming dependent edges for [node].
     */
    fun inDegree(node: String): Int = getDependents(node).size

    /**
     * Returns an adjacency map from each node to its direct dependencies.
     */
    fun getAdjacencyMap(): Map<String, Set<String>> = withReadLock {
        getAllNodes().associateWith { node -> getDependencies(node) }
    }

    /**
     * Returns a reverse adjacency map from each node to its direct dependents.
     */
    fun getReverseAdjacencyMap(): Map<String, Set<String>> = withReadLock {
        getAllNodes().associateWith { node -> getDependents(node) }
    }

    /**
     * Returns a deterministic summary of the graph's current state.
     */
    fun getSummary(): Map<String, Any> = withReadLock {
        val nodes = getAllNodes()
        mapOf(
            "nodeCount" to nodes.size,
            "totalNodes" to nodes.size,
            "nodes" to nodes.toList(),
            "edgeCount" to getEdgeCount(),
            "totalEdges" to getEdgeCount(),
            "edges" to getEdges().sortedBy { it.first + "|" + it.second },
            "hasCycle" to hasCycle(),
            "isAcyclic" to isAcyclic(),
            "topologicalOrder" to (getTopologicalOrder() ?: emptyList<String>())
        )
    }
}
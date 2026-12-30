package com.kalan.scheduler

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/**
 * A JobResultListener implementation that aggregates the outcomes of multiple jobs.
 * This is useful for monitoring the overall health of a job group or a batch.
 */
class JobResultTracker : JobResultListener {
    private val lastResults = ConcurrentHashMap<String, JobResult>()
    private val resultTypeCountsByJob = ConcurrentHashMap<String, ConcurrentHashMap<Class<out JobResult>, AtomicInteger>>()

    override fun onResult(jobId: String, result: JobResult) {
        lastResults[jobId] = result
        val resultType = result::class.java
        resultTypeCountsByJob
            .computeIfAbsent(jobId) { ConcurrentHashMap() }
            .computeIfAbsent(resultType) { AtomicInteger(0) }
            .incrementAndGet()
    }

    private fun countResults(jobId: String, resultClass: Class<out JobResult>): Int {
        return resultTypeCountsByJob[jobId]?.entries?.sumOf { (resultType, count) ->
            if (resultClass.isAssignableFrom(resultType)) count.get() else 0
        } ?: 0
    }

    fun getSuccessCount(jobId: String): Int =
        countResults(jobId, JobResult.Success::class.java)

    fun getSuccessCount(): Int = getTotalSuccessCount()

    fun getFailureCount(jobId: String): Int =
        countResults(jobId, JobResult.Failure::class.java)

    fun getFailureCount(): Int = getTotalFailureCount()

    fun getFailureRate(jobId: String): Double {
        val total = getTotalExecutionCount(jobId)
        return if (total == 0) 0.0 else getFailureCount(jobId).toDouble() / total
    }

    fun getLastResult(jobId: String): JobResult? = lastResults[jobId]

    fun isJobHealthy(jobId: String, failureThreshold: Int = 3): Boolean {
        return getFailureCount(jobId) < failureThreshold
    }

    fun getHealthStatus(jobId: String): JobHealth =
        if (isJobHealthy(jobId)) JobHealth.HEALTHY else JobHealth.UNHEALTHY

    fun getHealthStatus(jobId: String, failureThreshold: Int): JobHealth =
        if (isJobHealthy(jobId, failureThreshold)) JobHealth.HEALTHY else JobHealth.UNHEALTHY

    fun getSuccessRate(jobId: String): Double {
        val successes = getSuccessCount(jobId)
        val total = getTotalExecutionCount(jobId)
        return if (total == 0) 0.0 else successes.toDouble() / total
    }

    fun getSuccessRate(): Double = getOverallSuccessRate()

    fun getFailureRate(): Double = getOverallFailureRate()

    fun getTotalSuccessCount(): Int =
        resultTypeCountsByJob.values.sumOf { counts ->
            counts.filterKeys { JobResult.Success::class.java.isAssignableFrom(it) }.values.sumOf { it.get() }
        }

    fun getTotalFailureCount(): Int =
        resultTypeCountsByJob.values.sumOf { counts ->
            counts.filterKeys { JobResult.Failure::class.java.isAssignableFrom(it) }.values.sumOf { it.get() }
        }

    fun getTotalExecutionCount(): Int =
        resultTypeCountsByJob.values.sumOf { counts -> counts.values.sumOf { it.get() } }

    fun getTotalExecutionCount(jobId: String): Int =
        resultTypeCountsByJob[jobId]?.values?.sumOf { it.get() } ?: 0

    fun getOverallFailureRate(): Double {
        val total = getTotalExecutionCount()
        return if (total == 0) 0.0 else getTotalFailureCount().toDouble() / total
    }

    fun getOverallSuccessRate(): Double {
        val total = getTotalExecutionCount()
        return if (total == 0) 0.0 else getTotalSuccessCount().toDouble() / total
    }

    fun getTrackedJobIds(): Set<String> =
        sortedSetOf<String>().apply {
            addAll(lastResults.keys)
            addAll(resultTypeCountsByJob.keys)
        }

    fun getUnhealthyJobs(failureThreshold: Int = 3): List<String> {
        return getTrackedJobIds().filter { getFailureCount(it) >= failureThreshold }.sorted()
    }

    fun getHealthyJobs(failureThreshold: Int = 3): Set<String> {
        val tracked = getTrackedJobIds()
        val unhealthy = getUnhealthyJobs(failureThreshold).toSet()
        return tracked - unhealthy
    }

    fun clear(jobId: String) {
        lastResults.remove(jobId)
        resultTypeCountsByJob.remove(jobId)
    }

    fun clearAll() {
        lastResults.clear()
        resultTypeCountsByJob.clear()
    }

    fun getSummary(jobId: String): Map<String, Any> {
        val successes = getSuccessCount(jobId)
        val failures = getFailureCount(jobId)
        val total = getTotalExecutionCount(jobId)
        return mapOf(
            "jobId" to jobId,
            "total" to total,
            "successfulExecutions" to successes,
            "successes" to successes,
            "failedExecutions" to failures,
            "failures" to failures,
            "successRate" to getSuccessRate(jobId),
            "failureRate" to getFailureRate(jobId),
            "lastResult" to (getLastResult(jobId) ?: "NONE"),
            "mostCommonResultType" to (getMostCommonResultType(jobId)?.name ?: "NONE"),
            "resultTypeCounts" to getResultTypeCounts(jobId)
        )
    }

    /**
     * Returns an aggregate summary of all tracked jobs, including the number of
     * tracked jobs, total executions, success and failure counts, overall failure
     * rate, and the most frequently recorded result type (or null when empty).
     */
    fun getOverallSummary(): Map<String, Any> {
        val successes = getTotalSuccessCount()
        val failures = getTotalFailureCount()
        val total = getTotalExecutionCount()
        return mapOf(
            "trackedJobs" to getTrackedJobIds().size,
            "totalExecutions" to total,
            "successes" to successes,
            "failures" to failures,
            "overallSuccessRate" to getOverallSuccessRate(),
            "overallFailureRate" to getOverallFailureRate(),
            "mostCommonResultType" to (getMostCommonResultType()?.name ?: "NONE"),
            "resultTypeCounts" to getResultTypeCounts()
        )
    }

    /**
     * Alias for [getOverallSummary].
     */
    fun getSummary(): Map<String, Any> = getOverallSummary()

    /**
     * Alias for [getSummary], matching the job-oriented naming style used by other
     * summary APIs.
     */
    fun getJobSummary(jobId: String): Map<String, Any> = getSummary(jobId)

    /**
     * Returns the number of recorded results whose runtime type is assignable to
     * [resultClass], including subclasses of the requested result type.
     */
    fun getResultTypeCount(resultClass: Class<out JobResult>): Int =
        resultTypeCountsByJob.values.sumOf { counts ->
            counts.filterKeys { resultClass.isAssignableFrom(it) }.values.sumOf { it.get() }
        }

    /**
     * Returns the number of recorded results for [jobId] whose runtime type is
     * assignable to [resultClass], including subclasses of the requested result
     * type.
     */
    fun getResultTypeCount(jobId: String, resultClass: Class<out JobResult>): Int {
        val counts = resultTypeCountsByJob[jobId] ?: return 0
        return counts.filterKeys { resultClass.isAssignableFrom(it) }.values.sumOf { it.get() }
    }

    /**
     * Returns an immutable snapshot of recorded result counts keyed by result type,
     * aggregated across all tracked jobs. The snapshot is sorted by result type name
     * so its iteration order remains deterministic regardless of the underlying
     * concurrent map traversal order.
     */
    fun getResultTypeCounts(): Map<Class<out JobResult>, Int> {
        val aggregated = mutableMapOf<Class<out JobResult>, Int>()
        resultTypeCountsByJob.values.forEach { counts ->
            counts.forEach { (resultType, count) ->
                aggregated[resultType] = (aggregated[resultType] ?: 0) + count.get()
            }
        }
        val sorted = java.util.TreeMap<Class<out JobResult>, Int>(compareBy { it.name })
        sorted.putAll(aggregated)
        return java.util.Collections.unmodifiableMap(sorted)
    }

    /**
     * Returns an immutable snapshot of recorded result counts keyed by result type
     * for a single job. The snapshot is sorted by result type name so its
     * iteration order remains deterministic regardless of the underlying
     * concurrent map traversal order.
     */
    fun getResultTypeCounts(jobId: String): Map<Class<out JobResult>, Int> {
        val counts = resultTypeCountsByJob[jobId] ?: return emptyMap()
        val sorted = java.util.TreeMap<Class<out JobResult>, Int>(compareBy { it.name })
        counts.forEach { (resultType, count) ->
            sorted[resultType] = count.get()
        }
        return java.util.Collections.unmodifiableMap(sorted)
    }

    /**
     * Returns the most frequently recorded result type, or null when no results
     * have been recorded yet. Ties are broken by the result type name.
     */
    fun getMostCommonResultType(): Class<out JobResult>? =
        getResultTypeCounts().entries
            .sortedWith(compareByDescending { it.value }.thenBy { it.key.name })
            .firstOrNull()
            ?.key

    /**
     * Returns the most frequently recorded result type for [jobId], or null when
     * no results have been recorded for that job. Ties are broken by the result
     * type name.
     */
    fun getMostCommonResultType(jobId: String): Class<out JobResult>? =
        getResultTypeCounts(jobId).entries
            .sortedWith(compareByDescending { it.value }.thenBy { it.key.name })
            .firstOrNull()
            ?.key

    /**
     * Returns an aggregate health summary for all tracked jobs. Jobs with at least
     * [failureThreshold] recorded failures are considered unhealthy.
     */
    fun getHealthSummary(failureThreshold: Int = 3): Map<String, Any> {
        val trackedJobIds = getTrackedJobIds()
        val unhealthyJobIds = getUnhealthyJobs(failureThreshold).toSet()
        val healthyJobIds = trackedJobIds - unhealthyJobIds
        return mapOf(
            "trackedJobs" to trackedJobIds.size,
            "healthyJobs" to healthyJobIds.size,
            "unhealthyJobs" to unhealthyJobIds.size,
            "healthyJobIds" to healthyJobIds.sorted(),
            "unhealthyJobIds" to unhealthyJobIds.sorted(),
            "healthRate" to if (trackedJobIds.isEmpty()) 1.0 else healthyJobIds.size.toDouble() / trackedJobIds.size,
            "failureThreshold" to failureThreshold
        )
    }

    /**
     * Returns a health summary for a single tracked job. The job is considered
     * healthy when its recorded failure count is below [failureThreshold].
     */
    fun getJobHealthSummary(jobId: String, failureThreshold: Int): Map<String, Any> {
        val successes = getSuccessCount(jobId)
        val failures = getFailureCount(jobId)
        val total = getTotalExecutionCount(jobId)
        val healthy = failures < failureThreshold
        return mapOf(
            "jobId" to jobId,
            "healthy" to healthy,
            "isHealthy" to healthy,
            "healthStatus" to if (healthy) "HEALTHY" else "UNHEALTHY",
            "successes" to successes,
            "failures" to failures,
            "total" to total,
            "successRate" to getSuccessRate(jobId),
            "failureRate" to getFailureRate(jobId),
            "lastResult" to (getLastResult(jobId) ?: "NONE"),
            "mostCommonResultType" to (getMostCommonResultType(jobId)?.name ?: "NONE"),
            "resultTypeCounts" to getResultTypeCounts(jobId),
            "failureThreshold" to failureThreshold
        )
    }

    fun getJobHealthSummary(jobId: String): Map<String, Any> =
        getJobHealthSummary(jobId, 3)

    /**
     * Alias for [getJobHealthSummary], matching the aggregate naming style used
     * by the audit log and health check manager.
     */
    fun getHealthSummary(jobId: String): Map<String, Any> =
        getJobHealthSummary(jobId)

    /**
     * Alias for [getJobHealthSummary], matching the aggregate naming style used
     * by the audit log and health check manager.
     */
    fun getHealthSummary(jobId: String, failureThreshold: Int): Map<String, Any> =
        getJobHealthSummary(jobId, failureThreshold)

    /**
     * Alias for [getHealthSummary], matching the aggregate naming style used by
     * the audit log.
     */
    fun getOverallHealthSummary(failureThreshold: Int = 3): Map<String, Any> =
        getHealthSummary(failureThreshold)

    /**
     * Job-specific overall health aliases, matching the naming style used by the
     * audit log.
     */
    fun getOverallHealthSummary(jobId: String): Map<String, Any> =
        getJobHealthSummary(jobId)

    fun getOverallHealthSummary(jobId: String, failureThreshold: Int): Map<String, Any> =
        getJobHealthSummary(jobId, failureThreshold)

    /**
     * No-arg aggregate alias for [getJobSummary], matching the naming style used
     * by other summary APIs.
     */
    fun getJobSummary(): Map<String, Any> = getOverallSummary()

    /**
     * No-arg aggregate alias for [getJobHealthSummary], matching the naming style
     * used by other summary APIs.
     */
    fun getJobHealthSummary(): Map<String, Any> = getHealthSummary()

    /**
     * Threshold-aware aggregate alias for [getJobHealthSummary], matching the
     * naming style used by the health check manager and audit log.
     */
    fun getJobHealthSummary(failureThreshold: Int): Map<String, Any> =
        getHealthSummary(failureThreshold)

    /**
     * Threshold-aware alias for the aggregate health summary using the generic
     * summary naming style.
     */
    fun getSummary(failureThreshold: Int): Map<String, Any> =
        getHealthSummary(failureThreshold)

    /**
     * Threshold-aware per-job health summary using the generic summary naming
     * style.
     */
    fun getSummary(jobId: String, failureThreshold: Int): Map<String, Any> =
        getJobHealthSummary(jobId, failureThreshold)

    /**
     * Threshold-aware aggregate health summary using the job-oriented naming
     * style.
     */
    fun getJobSummary(failureThreshold: Int): Map<String, Any> =
        getHealthSummary(failureThreshold)

    /**
     * Threshold-aware per-job health summary using the job-oriented naming
     * style.
     */
    fun getJobSummary(jobId: String, failureThreshold: Int): Map<String, Any> =
        getJobHealthSummary(jobId, failureThreshold)

    /**
     * Threshold-aware aggregate health summary using the overall naming style.
     */
    fun getOverallSummary(failureThreshold: Int): Map<String, Any> =
        getHealthSummary(failureThreshold)

    /**
     * Returns health summaries for every tracked job.
     */
    fun getHealthSummaries(): List<Map<String, Any>> =
        getTrackedJobIds().map { getJobHealthSummary(it) }

    /**
     * Returns threshold-aware health summaries for every tracked job.
     */
    fun getHealthSummaries(failureThreshold: Int): List<Map<String, Any>> =
        getTrackedJobIds().map { getJobHealthSummary(it, failureThreshold) }

    /**
     * Additional consistent health summary aliases.
     */
    fun getJobHealthSummaries(): List<Map<String, Any>> = getHealthSummaries()

    fun getJobHealthSummaries(failureThreshold: Int): List<Map<String, Any>> =
        getHealthSummaries(failureThreshold)

    /**
     * Alias for [clearAll], matching the clearing convention used by other
     * components.
     */
    fun clear(): Unit = clearAll()
}

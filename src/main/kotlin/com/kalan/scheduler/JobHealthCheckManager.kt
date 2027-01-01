package com.kalan.scheduler

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.logging.Logger

/**
 * Actively monitors the health of jobs and triggers callbacks when a job becomes unhealthy.
 */
class JobHealthCheckManager(
    private val scheduler: KalanScheduler,
    private val checkIntervalMs: Long = 60000,
    private val failureThreshold: Double = 0.5,
    private val minAttemptsForHealthCheck: Int = 5
) {
    private val logger = Logger.getLogger(JobHealthCheckManager::class.java.name)
    private val isRunning = AtomicBoolean(false)
    private val healthListeners = java.util.concurrent.CopyOnWriteArrayList<JobHealthListener>()
    private val unhealthyJobs = ConcurrentHashMap.newKeySet<String>()

    fun addListener(listener: JobHealthListener) {
        healthListeners.add(listener)
    }

    fun removeListener(listener: JobHealthListener) {
        healthListeners.remove(listener)
    }

    fun start() {
        if (isRunning.getAndSet(true)) return

        try {
            scheduler.scheduleAtFixedRate("kalan-internal-health-check", 0, checkIntervalMs) {
                checkAllJobsHealth()
                null
            }
        } catch (e: Exception) {
            isRunning.set(false)
            throw e
        }
    }

    fun stop() {
        if (!isRunning.getAndSet(false)) return

        try {
            scheduler.cancel("kalan-internal-health-check")
        } catch (e: Exception) {
            logger.warning("Failed to cancel health check job: ${e.message}")
        }
        unhealthyJobs.clear()
    }

    /**
     * Returns whether the health check manager is currently running.
     */
    fun isRunning(): Boolean = isRunning.get()

    private fun checkAllJobsHealth() {
        val jobs = scheduler.listAllJobs()
        jobs.forEach {
            val stats = it.getStatistics()
            val total = stats.totalAttempts
            val failureRate = stats.failureRate

            if (total >= minAttemptsForHealthCheck && failureRate > failureThreshold) {
                if (unhealthyJobs.add(it.id)) {
                    notifyHealthChange(it, JobHealth.UNHEALTHY)
                }
            } else if (unhealthyJobs.contains(it.id)) {
                // Recovered
                unhealthyJobs.remove(it.id)
                notifyHealthChange(it, JobHealth.HEALTHY)
            }
        }
    }

    private fun notifyHealthChange(job: Job, health: JobHealth) {
        logger.warning("Job ${job.id} health changed to $health")
        healthListeners.forEach { it.onHealthChange(job.id, health) }
    }

    fun getHealthStatus(jobId: String): JobHealth =
        if (unhealthyJobs.contains(jobId)) JobHealth.UNHEALTHY else JobHealth.HEALTHY

    fun getHealthStatus(jobId: String, failureThreshold: Double): JobHealth {
        val healthy = getJobHealthSummary(jobId, failureThreshold)["healthy"] == true
        return if (healthy) JobHealth.HEALTHY else JobHealth.UNHEALTHY
    }

    fun isJobHealthy(jobId: String): Boolean = getHealthStatus(jobId) == JobHealth.HEALTHY

    fun isJobHealthy(jobId: String, failureThreshold: Double): Boolean =
        getJobHealthSummary(jobId, failureThreshold)["healthy"] == true

    fun getHealthyJobs(): Set<String> {
        val allJobIds = scheduler.listAllJobs().map { it.id }.toSet()
        return allJobIds.filter { !unhealthyJobs.contains(it) }.toSet()
    }

    fun getHealthyJobs(failureThreshold: Double): Set<String> {
        return scheduler.listAllJobs()
            .filter { job ->
                val stats = job.getStatistics()
                val total = stats.totalAttempts
                val failureRate = stats.failureRate
                total < minAttemptsForHealthCheck || failureRate <= failureThreshold
            }
            .map { it.id }
            .toSet()
    }

    fun getHealthyJobIds(): Set<String> = getHealthyJobs()

    fun getHealthyJobIds(failureThreshold: Double): Set<String> = getHealthyJobs(failureThreshold)

    fun getHealthSummary(): Map<String, Any> {
        val jobs = scheduler.listAllJobs()
        val unhealthy = getUnhealthyJobs()
        val healthy = jobs.size - unhealthy.size
        return mapOf(
            "totalJobs" to jobs.size,
            "healthyJobs" to healthy.coerceAtLeast(0),
            "unhealthyJobs" to unhealthy.size,
            "healthyJobIds" to getHealthyJobs().sorted(),
            "unhealthyJobIds" to unhealthy.sorted(),
            "healthRate" to if (jobs.isEmpty()) 0.0 else healthy.toDouble() / jobs.size,
            "failureThreshold" to failureThreshold,
            "minAttemptsForHealthCheck" to minAttemptsForHealthCheck,
            "checkIntervalMs" to checkIntervalMs,
            "isRunning" to isRunning.get()
        )
    }

    fun getHealthSummary(failureThreshold: Double): Map<String, Any> {
        val jobs = scheduler.listAllJobs()
        val healthyJobIds = mutableListOf<String>()
        val unhealthyJobIds = mutableListOf<String>()
        for (job in jobs) {
            val stats = job.getStatistics()
            val total = stats.totalAttempts
            val failureRate = stats.failureRate
            val healthy = total < minAttemptsForHealthCheck || failureRate <= failureThreshold
            if (healthy) healthyJobIds.add(job.id) else unhealthyJobIds.add(job.id)
        }
        healthyJobIds.sort()
        unhealthyJobIds.sort()
        val healthyCount = healthyJobIds.size
        return mapOf(
            "totalJobs" to jobs.size,
            "healthyJobs" to healthyCount.coerceAtLeast(0),
            "unhealthyJobs" to unhealthyJobIds.size,
            "healthyJobIds" to healthyJobIds,
            "unhealthyJobIds" to unhealthyJobIds,
            "healthRate" to if (jobs.isEmpty()) 0.0 else healthyCount.toDouble() / jobs.size,
            "failureThreshold" to failureThreshold,
            "minAttemptsForHealthCheck" to minAttemptsForHealthCheck,
            "checkIntervalMs" to checkIntervalMs,
            "isRunning" to isRunning.get()
        )
    }

    fun getUnhealthyJobs(): Set<String> = unhealthyJobs.toSet()

    fun getUnhealthyJobIds(): Set<String> = getUnhealthyJobs()

    fun getUnhealthyJobIds(failureThreshold: Double): Set<String> = getUnhealthyJobs(failureThreshold)

    fun getUnhealthyJobs(failureThreshold: Double): Set<String> {
        return scheduler.listAllJobs()
            .filter { job ->
                val stats = job.getStatistics()
                val total = stats.totalAttempts
                val failureRate = stats.failureRate
                total >= minAttemptsForHealthCheck && failureRate > failureThreshold
            }
            .map { it.id }
            .toSet()
    }

    /**
     * Returns a detailed health summary for a single job. Jobs that have not been
     * registered with the scheduler are reported as absent.
     */
    fun getJobHealthSummary(jobId: String): Map<String, Any> {
        val job = scheduler.getJobInfo(jobId)
        val health = getHealthStatus(jobId)
        val isHealthy = health == JobHealth.HEALTHY
        if (job == null) {
            return mapOf(
                "jobId" to jobId,
                "exists" to false,
                "health" to health,
                "healthStatus" to health,
                "isHealthy" to isHealthy,
                "healthy" to isHealthy
            )
        }
        val stats = job.getStatistics()
        return mapOf(
            "jobId" to jobId,
            "exists" to true,
            "health" to health,
            "healthStatus" to health,
            "isHealthy" to isHealthy,
            "healthy" to isHealthy,
            "jobStatus" to job.getJobStatus(),
            "totalAttempts" to stats.totalAttempts,
            "failureRate" to stats.failureRate,
            "failureThreshold" to failureThreshold,
            "minAttemptsForHealthCheck" to minAttemptsForHealthCheck
        )
    }

    /**
     * Returns a detailed health summary for a single job using an explicit failure
     * threshold. The cached health status is retained so callers can override the
     * reported threshold without changing the manager's recorded health state.
     */
    fun getJobHealthSummary(jobId: String, failureThreshold: Double): Map<String, Any> {
        val job = scheduler.getJobInfo(jobId)
        if (job == null) {
            val health = getHealthStatus(jobId)
            val isHealthy = health == JobHealth.HEALTHY
            return mapOf(
                "jobId" to jobId,
                "exists" to false,
                "health" to health,
                "healthStatus" to health,
                "isHealthy" to isHealthy,
                "healthy" to isHealthy,
                "failureThreshold" to failureThreshold
            )
        }
        val stats = job.getStatistics()
        val total = stats.totalAttempts
        val failureRate = stats.failureRate
        val healthy = total < minAttemptsForHealthCheck || failureRate <= failureThreshold
        val health = if (healthy) JobHealth.HEALTHY else JobHealth.UNHEALTHY
        return mapOf(
            "jobId" to jobId,
            "exists" to true,
            "health" to health,
            "healthStatus" to health,
            "isHealthy" to healthy,
            "healthy" to healthy,
            "jobStatus" to job.getJobStatus(),
            "totalAttempts" to total,
            "failureRate" to failureRate,
            "failureThreshold" to failureThreshold,
            "minAttemptsForHealthCheck" to minAttemptsForHealthCheck
        )
    }

    /**
     * Returns detailed health summaries for all jobs currently known to the
     * scheduler.
     */
    fun getHealthSummaries(): List<Map<String, Any>> =
        scheduler.listAllJobs().map { getJobHealthSummary(it.id) }

    /**
     * Alias for [getHealthSummary], matching the aggregate naming style used by
     * other summary APIs.
     */
    fun getSummary(): Map<String, Any> = getHealthSummary()

    /**
     * Alias for [getJobHealthSummary].
     */
    fun getSummary(jobId: String): Map<String, Any> = getJobHealthSummary(jobId)

    /**
     * Alias for [getJobHealthSummary], matching the aggregate naming style used
     * by other summary APIs.
     */
    fun getHealthSummary(jobId: String): Map<String, Any> = getJobHealthSummary(jobId)

    /**
     * Alias for [getJobHealthSummary] for a single job.
     */
    fun getHealthSummary(jobId: String, failureThreshold: Double): Map<String, Any> = getJobHealthSummary(jobId, failureThreshold)

    /**
     * No-arg aggregate alias for [getJobHealthSummary], matching the naming
     * style used by other summary APIs.
     */
    fun getJobHealthSummary(): Map<String, Any> = getHealthSummary()

    /**
     * Alias for [getJobHealthSummary], matching the job-oriented naming style
     * used by other summary APIs.
     */
    fun getJobSummary(jobId: String): Map<String, Any> = getJobHealthSummary(jobId)

    /**
     * No-arg aggregate alias for [getJobSummary], matching the naming style used
     * by other summary APIs.
     */
    fun getJobSummary(): Map<String, Any> = getHealthSummary()

    /**
     * Aggregate alias matching the naming style used by the audit log.
     */
    fun getOverallHealthSummary(): Map<String, Any> = getHealthSummary()

    /**
     * Aggregate threshold-aware alias matching the naming style used by the audit log.
     */
    fun getOverallHealthSummary(failureThreshold: Double): Map<String, Any> = getHealthSummary(failureThreshold)

    /**
     * Aggregate alias matching the naming style used by other components.
     */
    fun getOverallSummary(): Map<String, Any> = getHealthSummary()

    /**
     * Threshold-aware aggregate alias matching the no-threshold aggregate summary.
     */
    fun getSummary(failureThreshold: Double): Map<String, Any> = getHealthSummary(failureThreshold)

    /**
     * Threshold-aware alias for [getJobHealthSummary].
     */
    fun getSummary(jobId: String, failureThreshold: Double): Map<String, Any> =
        getJobHealthSummary(jobId, failureThreshold)

    /**
     * Threshold-aware aggregate alias matching the job-oriented summary naming.
     */
    fun getJobSummary(failureThreshold: Double): Map<String, Any> = getHealthSummary(failureThreshold)

    /**
     * Threshold-aware alias for [getJobHealthSummary].
     */
    fun getJobSummary(jobId: String, failureThreshold: Double): Map<String, Any> =
        getJobHealthSummary(jobId, failureThreshold)

    /**
     * Threshold-aware aggregate alias for [getJobHealthSummary].
     */
    fun getJobHealthSummary(failureThreshold: Double): Map<String, Any> = getHealthSummary(failureThreshold)

    /**
     * Threshold-aware aggregate alias matching the naming style used by other components.
     */
    fun getOverallSummary(failureThreshold: Double): Map<String, Any> = getHealthSummary(failureThreshold)

    /**
     * Threshold-aware variant of [getHealthSummaries].
     */
    fun getHealthSummaries(failureThreshold: Double): List<Map<String, Any>> =
        scheduler.listAllJobs().map { getJobHealthSummary(it.id, failureThreshold) }

    /**
     * Additional consistent health summary aliases.
     */
    fun getJobHealthSummaries(): List<Map<String, Any>> = getHealthSummaries()

    fun getJobHealthSummaries(failureThreshold: Double): List<Map<String, Any>> =
        getHealthSummaries(failureThreshold)

    fun getUnhealthyJobs(failureThreshold: Double): Set<String> {
        return scheduler.listAllJobs()
            .filter { job ->
                val stats = job.getStatistics()
                val total = stats.totalAttempts
                val failureRate = stats.failureRate
                total >= minAttemptsForHealthCheck && failureRate > failureThreshold
            }
            .map { it.id }
            .toSet()
    }

    /**
     * Alias for [getJobHealthSummary] for a single job, matching the overall
     * health naming style used by the other tracking components.
     */
    fun getOverallHealthSummary(jobId: String): Map<String, Any> = getJobHealthSummary(jobId)

    /**
     * Threshold-aware alias for [getJobHealthSummary], matching the overall
     * health naming style used by the other tracking components.
     */
    fun getOverallHealthSummary(jobId: String, failureThreshold: Double): Map<String, Any> =
        getJobHealthSummary(jobId, failureThreshold)
}

/**
 * Listener for job health changes.
 */
fun interface JobHealthListener {
    fun onHealthChange(jobId: String, health: JobHealth)
}

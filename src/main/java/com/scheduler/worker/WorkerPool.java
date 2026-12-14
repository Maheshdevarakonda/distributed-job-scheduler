package com.scheduler.worker;

import com.scheduler.config.SchedulerProperties;
import com.scheduler.model.Job;
import com.scheduler.repository.JobRepository;
import com.scheduler.service.RetryBackoff;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class WorkerPool implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(WorkerPool.class);

    private final JobRepository repository;
    private final JobHandlerRegistry registry;
    private final SchedulerProperties properties;
    private final String nodeId = UUID.randomUUID().toString().substring(0, 8);
    private volatile boolean running = false;
    private ExecutorService workerExecutor;
    private ScheduledExecutorService heartbeatExecutor;

    public WorkerPool(JobRepository repository, JobHandlerRegistry registry, SchedulerProperties properties) {
        this.repository = repository;
        this.registry = registry;
        this.properties = properties;
    }

    @Override
    public void start() {
        if (!properties.workerEnabled() || running) {
            return;
        }
        running = true;
        int heartbeatThreads = Math.max(1, Math.min(4, properties.workerCount()));
        heartbeatExecutor = Executors.newScheduledThreadPool(heartbeatThreads, r -> {
            Thread t = new Thread(r, "heartbeat-" + nodeId);
            t.setDaemon(true);
            return t;
        });

        AtomicInteger threadCounter = new AtomicInteger(1);
        workerExecutor = Executors.newFixedThreadPool(properties.workerCount(),
                r -> new Thread(r, "worker-" + nodeId + "-" + threadCounter.getAndIncrement()));

        for (int i = 1; i <= properties.workerCount(); i++) {
            String workerId = "worker-" + nodeId + "-" + i;
            workerExecutor.submit(() -> workerLoop(workerId));
        }
        log.info("WorkerPool started with {} workers (pollIntervalMs={}, leaseDurationMs={})",
                properties.workerCount(), properties.pollIntervalMs(), properties.leaseDurationMs());
    }

    private void workerLoop(String workerId) {
        while (running) {
            boolean processed = runSinglePollCycle(workerId);
            if (!processed && running) {
                try {
                    Thread.sleep(properties.pollIntervalMs());
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    /**
     * Claims and executes at most one ready job. Returns true if a job was claimed.
     */
    public boolean runSinglePollCycle(String workerId) {
        try {
            Optional<Job> claimed = repository.claimNextJob(workerId, properties.leaseDurationMs());
            if (claimed.isEmpty()) {
                return false;
            }
            executeJob(claimed.get());
            return true;
        } catch (Exception ex) {
            log.error("Worker {} poll error", workerId, ex);
            return false;
        }
    }

    private void executeJob(Job job) {
        AtomicBoolean finished = new AtomicBoolean(false);
        ScheduledFuture<?> heartbeat = scheduleHeartbeat(job, finished);
        try {
            String result = registry.getRequired(job.type()).execute(job);
            finished.set(true);
            boolean updated = repository.markSucceededAndUnblockChildren(job.id(), job.fenceToken(), result);
            if (!updated) {
                log.warn("Rejected stale success result for job {} (fenceToken={})", job.id(), job.fenceToken());
            }
        } catch (Exception ex) {
            finished.set(true);
            handleFailure(job, ex.getMessage());
        } finally {
            finished.set(true);
            if (heartbeat != null) {
                heartbeat.cancel(false);
            }
        }
    }

    private ScheduledFuture<?> scheduleHeartbeat(Job job, AtomicBoolean finished) {
        if (heartbeatExecutor == null || heartbeatExecutor.isShutdown()) {
            return null;
        }
        return heartbeatExecutor.scheduleAtFixedRate(() -> {
            if (finished.get()) {
                return;
            }
            try {
                boolean renewed = repository.renewLease(job.id(), job.fenceToken(), properties.leaseDurationMs());
                if (!renewed && !finished.get()) {
                    log.warn("Heartbeat stopped: lost lease for job {} (fenceToken={})", job.id(), job.fenceToken());
                }
            } catch (Exception ex) {
                if (!finished.get()) {
                    log.warn("Heartbeat failed for job {}: {}", job.id(), ex.getMessage());
                }
            }
        }, properties.heartbeatIntervalMs(), properties.heartbeatIntervalMs(), TimeUnit.MILLISECONDS);
    }

    private void handleFailure(Job job, String error) {
        if (job.attempts() <= job.maxRetries()) {
            long backoffMs = RetryBackoff.computeDelayMs(
                    job.attempts(), properties.baseBackoffMs(), properties.maxBackoffMs());
            boolean updated = repository.scheduleRetry(job.id(), job.fenceToken(), backoffMs, error);
            if (!updated) {
                log.warn("Rejected stale retry update for job {} (fenceToken={})", job.id(), job.fenceToken());
            } else {
                log.warn("Job {} failed on attempt {}; retrying in {}ms", job.id(), job.attempts(), backoffMs);
            }
        } else {
            boolean updated = repository.markDead(job.id(), job.fenceToken(), error);
            if (!updated) {
                log.warn("Rejected stale DLQ update for job {} (fenceToken={})", job.id(), job.fenceToken());
            } else {
                log.error("Job {} exhausted {} retries and moved to DLQ", job.id(), job.maxRetries());
            }
        }
    }

    @Override
    public void stop() {
        if (!running) {
            return;
        }
        log.info("Shutting down WorkerPool gracefully...");
        running = false;
        if (workerExecutor != null) {
            workerExecutor.shutdown();
            try {
                if (!workerExecutor.awaitTermination(properties.shutdownTimeoutSeconds(), TimeUnit.SECONDS)) {
                    log.warn("Timed out waiting for in-flight jobs; forcing shutdown");
                    workerExecutor.shutdownNow();
                }
            } catch (InterruptedException ex) {
                workerExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        if (heartbeatExecutor != null) {
            heartbeatExecutor.shutdownNow();
        }
        log.info("WorkerPool stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}

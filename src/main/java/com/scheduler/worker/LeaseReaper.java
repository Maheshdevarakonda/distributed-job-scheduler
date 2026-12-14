package com.scheduler.worker;

import com.scheduler.config.SchedulerProperties;
import com.scheduler.repository.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Component
public class LeaseReaper implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(LeaseReaper.class);

    private final JobRepository repository;
    private final SchedulerProperties properties;
    private volatile boolean running = false;
    private ScheduledExecutorService executor;

    public LeaseReaper(JobRepository repository, SchedulerProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    @Override
    public void start() {
        if (!properties.workerEnabled() || running) {
            return;
        }
        running = true;
        executor = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "lease-reaper"));
        executor.scheduleWithFixedDelay(
                this::reapSafely,
                properties.reaperIntervalMs(),
                properties.reaperIntervalMs(),
                TimeUnit.MILLISECONDS
        );
        log.info("LeaseReaper started (reaperIntervalMs={})", properties.reaperIntervalMs());
    }

    private void reapSafely() {
        try {
            reapExpiredLeases();
        } catch (Exception ex) {
            log.error("Lease reaper error", ex);
        }
    }

    public int reapExpiredLeases() {
        int reaped = repository.reapExpiredLeases(properties.baseBackoffMs(), properties.maxBackoffMs());
        if (reaped > 0) {
            log.warn("Reaped {} expired job lease(s)", reaped);
        }
        return reaped;
    }

    @Override
    public void stop() {
        running = false;
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}

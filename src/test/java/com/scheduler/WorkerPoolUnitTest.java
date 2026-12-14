package com.scheduler;

import com.scheduler.config.SchedulerProperties;
import com.scheduler.model.Job;
import com.scheduler.model.JobStatus;
import com.scheduler.repository.JobRepository;
import com.scheduler.worker.JobHandlerRegistry;
import com.scheduler.worker.WorkerPool;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class WorkerPoolUnitTest {

    @Mock
    private JobRepository repository;

    @Test
    void gracefulShutdownWaitsForInFlightJobToFinish() throws Exception {
        JobHandlerRegistry registry = new JobHandlerRegistry();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch allowFinish = new CountDownLatch(1);
        AtomicBoolean completed = new AtomicBoolean(false);

        registry.register("slow", job -> {
            started.countDown();
            allowFinish.await(5, TimeUnit.SECONDS);
            completed.set(true);
            return "done";
        });

        UUID jobId = UUID.randomUUID();
        Instant now = Instant.now();
        Job job = new Job(jobId, "slow", "{}", JobStatus.RUNNING, 0, now, "w1", now.plusSeconds(10), 1L, 1, 3, null, null, null, now, now);

        when(repository.claimNextJob(anyString(), anyLong()))
                .thenReturn(Optional.of(job))
                .thenReturn(Optional.empty());
        when(repository.markSucceededAndUnblockChildren(jobId, 1L, "done")).thenReturn(true);

        SchedulerProperties props = new SchedulerProperties(20, true, 1, 10_000, 3_000, 2_000, 3, 1_000, 60_000, 5);
        WorkerPool pool = new WorkerPool(repository, registry, props);
        pool.start();

        assertThat(started.await(2, TimeUnit.SECONDS)).isTrue();

        Thread stopper = new Thread(pool::stop);
        stopper.start();

        Thread.sleep(50);
        assertThat(completed.get()).isFalse();

        allowFinish.countDown();
        stopper.join(3000);

        assertThat(completed.get()).isTrue();
        assertThat(pool.isRunning()).isFalse();
        verify(repository).markSucceededAndUnblockChildren(jobId, 1L, "done");
    }
}

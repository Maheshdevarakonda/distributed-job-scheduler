package com.scheduler;

import com.scheduler.api.JobResponse;
import com.scheduler.api.SubmitJobRequest;
import com.scheduler.model.JobStatus;
import com.scheduler.worker.JobHandlerRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "scheduler.worker-enabled=true",
                "scheduler.worker-count=8",
                "scheduler.poll-interval-ms=20",
                "scheduler.lease-duration-ms=1500",
                "scheduler.heartbeat-interval-ms=300",
                "scheduler.reaper-interval-ms=200",
                "scheduler.base-backoff-ms=50",
                "scheduler.max-backoff-ms=500"
        }
)
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class Phase4LoadAndFailureIntegrationTest {

    @Container
    @ServiceConnection
    @SuppressWarnings("resource")
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private JobHandlerRegistry registry;

    @Autowired
    private JdbcClient jdbc;

    @BeforeEach
    void cleanDb() {
        jdbc.sql("TRUNCATE TABLE job_dependencies, jobs").update();
    }

    @Test
    void loadTest500ConcurrentJobsExecuteExactlyOnce() throws Exception {
        int totalJobs = 500;
        ConcurrentHashMap<UUID, AtomicInteger> executions = new ConcurrentHashMap<>();
        CountDownLatch allExecuted = new CountDownLatch(totalJobs);

        registry.register("load", job -> {
            executions.computeIfAbsent(job.id(), k -> new AtomicInteger()).incrementAndGet();
            allExecuted.countDown();
            return "ok";
        });

        long startNanos = System.nanoTime();
        List<UUID> ids = new ArrayList<>(totalJobs);

        try (ExecutorService submitters = Executors.newFixedThreadPool(8)) {
            List<Callable<UUID>> tasks = new ArrayList<>(totalJobs);
            for (int i = 0; i < totalJobs; i++) {
                int idx = i;
                tasks.add(() -> {
                    JobResponse resp = rest.postForEntity(
                            "/api/jobs",
                            new SubmitJobRequest("load", "item-" + idx, idx % 10, 0L),
                            JobResponse.class
                    ).getBody();
                    return resp.id();
                });
            }
            for (Future<UUID> f : submitters.invokeAll(tasks)) {
                ids.add(f.get());
            }
        }

        assertThat(allExecuted.await(30, TimeUnit.SECONDS)).isTrue();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        double throughput = (totalJobs * 1000.0) / Math.max(1, elapsedMs);
        System.out.printf("MEASURED_LOAD_TEST jobs=%d elapsedMs=%d throughputJobsPerSec=%.2f%n",
                totalJobs, elapsedMs, throughput);

        // Allow final DB updates to flush
        Thread.sleep(250);

        for (UUID id : ids) {
            assertThat(executions.get(id).get()).isEqualTo(1);
            JobResponse job = rest.getForObject("/api/jobs/{id}", JobResponse.class, id);
            assertThat(job.status()).isEqualTo(JobStatus.SUCCEEDED);
        }
    }

    @Test
    void heartbeatKeepsLongJobAlivePastInitialLease() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        registry.register("long-heartbeat", job -> {
            runs.incrementAndGet();
            Thread.sleep(2200); // > leaseDurationMs (1500ms); requires heartbeat renewal
            return "alive";
        });

        JobResponse created = rest.postForEntity(
                "/api/jobs",
                new SubmitJobRequest("long-heartbeat", "work", 0, 0L, 2, null, null),
                JobResponse.class
        ).getBody();
        assertThat(created).isNotNull();

        JobResponse finished = awaitTerminalStatus(created.id(), 10_000);
        assertThat(finished.status()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(finished.fenceToken()).isEqualTo(1L);
        assertThat(runs.get()).isEqualTo(1);
    }

    @Test
    void crashedWorkerLeaseIsAutomaticallyReapedAndReassigned() throws Exception {
        UUID crashedJobId = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO jobs (id, type, payload, status, priority, scheduled_at, locked_by, lease_expires_at, fence_token, attempts, max_retries)
                VALUES (:id, 'echo', 'crashed-job', 'RUNNING', 0, NOW(), 'crashed-node', NOW() - INTERVAL '1 second', 1, 1, 2)
                """)
                .param("id", crashedJobId)
                .update();

        // Background LeaseReaper + WorkerPool should automatically recover & complete it
        JobResponse recovered = awaitTerminalStatus(crashedJobId, 10_000);
        assertThat(recovered.status()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(recovered.fenceToken()).isGreaterThanOrEqualTo(2L);
        assertThat(recovered.attempts()).isGreaterThanOrEqualTo(2);
        assertThat(recovered.result()).isEqualTo("echo:crashed-job");
    }

    @Test
    void concurrentDuplicateIdempotencyKeysCreateOnlyOneJob() throws Exception {
        String key = "concurrent-key-" + UUID.randomUUID();
        Set<UUID> returnedIds = ConcurrentHashMap.newKeySet();

        try (ExecutorService clients = Executors.newFixedThreadPool(10)) {
            List<Callable<Void>> calls = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                calls.add(() -> {
                    ResponseEntity<JobResponse> resp = rest.postForEntity(
                            "/api/jobs",
                            new SubmitJobRequest("echo", "dedup", 0, 0L, 1, key, null),
                            JobResponse.class
                    );
                    assertThat(resp.getStatusCode().is2xxSuccessful()).isTrue();
                    returnedIds.add(resp.getBody().id());
                    return null;
                });
            }
            for (Future<Void> f : clients.invokeAll(calls)) {
                f.get();
            }
        }

        assertThat(returnedIds).hasSize(1);
        UUID jobId = returnedIds.iterator().next();
        JobResponse finished = awaitTerminalStatus(jobId, 5_000);
        assertThat(finished.status()).isEqualTo(JobStatus.SUCCEEDED);
    }

    @Test
    void diamondDagExecutesInDependencyOrderUnderConcurrentWorkers() throws Exception {
        List<String> completionOrder = java.util.Collections.synchronizedList(new ArrayList<>());
        registry.register("dag-step", job -> {
            Thread.sleep(30);
            completionOrder.add(job.payload());
            return job.payload();
        });

        UUID root = rest.postForEntity("/api/jobs",
                new SubmitJobRequest("dag-step", "A", 0, 0L, 0, null, null), JobResponse.class).getBody().id();
        UUID left = rest.postForEntity("/api/jobs",
                new SubmitJobRequest("dag-step", "B", 0, 0L, 0, null, List.of(root)), JobResponse.class).getBody().id();
        UUID right = rest.postForEntity("/api/jobs",
                new SubmitJobRequest("dag-step", "C", 0, 0L, 0, null, List.of(root)), JobResponse.class).getBody().id();
        UUID sink = rest.postForEntity("/api/jobs",
                new SubmitJobRequest("dag-step", "D", 10, 0L, 0, null, List.of(left, right)), JobResponse.class).getBody().id();

        JobResponse finalSink = awaitTerminalStatus(sink, 10_000);
        assertThat(finalSink.status()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(completionOrder).hasSize(4);
        assertThat(completionOrder.getFirst()).isEqualTo("A");
        assertThat(completionOrder.getLast()).isEqualTo("D");
        assertThat(completionOrder.subList(1, 3)).containsExactlyInAnyOrder("B", "C");
    }

    private JobResponse awaitTerminalStatus(UUID id, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            JobResponse job = rest.getForObject("/api/jobs/{id}", JobResponse.class, id);
            if (job.status() == JobStatus.SUCCEEDED
                    || job.status() == JobStatus.DEAD
                    || job.status() == JobStatus.CANCELLED) {
                return job;
            }
            Thread.sleep(50);
        }
        return rest.getForObject("/api/jobs/{id}", JobResponse.class, id);
    }
}

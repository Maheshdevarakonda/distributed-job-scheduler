package com.scheduler;

import com.scheduler.api.AddDependencyRequest;
import com.scheduler.api.JobResponse;
import com.scheduler.api.SubmitJobRequest;
import com.scheduler.model.Job;
import com.scheduler.model.JobStatus;
import com.scheduler.repository.JobRepository;
import com.scheduler.worker.JobHandlerRegistry;
import com.scheduler.worker.LeaseReaper;
import com.scheduler.worker.WorkerPool;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "scheduler.worker-enabled=false",
                "scheduler.lease-duration-ms=300",
                "scheduler.base-backoff-ms=50",
                "scheduler.max-backoff-ms=500"
        }
)
@Testcontainers
class Phase3FaultToleranceIntegrationTest {

    @Container
    @ServiceConnection
    @SuppressWarnings("resource")
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private JobRepository repository;

    @Autowired
    private WorkerPool workerPool;

    @Autowired
    private LeaseReaper reaper;

    @Autowired
    private JobHandlerRegistry registry;

    @Autowired
    private JdbcClient jdbc;

    @BeforeEach
    void cleanDb() {
        jdbc.sql("TRUNCATE TABLE job_dependencies, jobs").update();
    }

    @Test
    void idempotencyKeyPreventsDuplicateJobCreation() {
        var req = new SubmitJobRequest("echo", "once", 0, 0L, 1, "idem-key-1", null);
        ResponseEntity<JobResponse> first = rest.postForEntity("/api/jobs", req, JobResponse.class);
        ResponseEntity<JobResponse> second = rest.postForEntity("/api/jobs", req, JobResponse.class);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(second.getBody().id()).isEqualTo(first.getBody().id());
    }

    @Test
    void retriesWithBackoffAndMovesToDlqWhenExhausted() throws InterruptedException {
        JobResponse created = rest.postForEntity(
                "/api/jobs",
                new SubmitJobRequest("fail", "boom", 0, 0L, 2, null, null),
                JobResponse.class
        ).getBody();
        assertThat(created).isNotNull();

        // Attempt 1 fails -> PENDING with 50ms backoff
        workerPool.runSinglePollCycle("w1");
        JobResponse after1 = rest.getForObject("/api/jobs/{id}", JobResponse.class, created.id());
        assertThat(after1.status()).isEqualTo(JobStatus.PENDING);
        assertThat(after1.attempts()).isEqualTo(1);

        Thread.sleep(70);
        // Attempt 2 fails -> PENDING with 100ms backoff
        workerPool.runSinglePollCycle("w1");
        JobResponse after2 = rest.getForObject("/api/jobs/{id}", JobResponse.class, created.id());
        assertThat(after2.status()).isEqualTo(JobStatus.PENDING);
        assertThat(after2.attempts()).isEqualTo(2);

        Thread.sleep(120);
        // Attempt 3 fails (maxRetries=2 exhausted) -> DEAD (DLQ)
        workerPool.runSinglePollCycle("w1");
        JobResponse dead = rest.getForObject("/api/jobs/{id}", JobResponse.class, created.id());
        assertThat(dead.status()).isEqualTo(JobStatus.DEAD);
        assertThat(dead.attempts()).isEqualTo(3);

        JobResponse[] dlq = rest.getForObject("/api/jobs/dlq", JobResponse[].class);
        assertThat(dlq).extracting(JobResponse::id).contains(created.id());
    }

    @Test
    void dagRunsParentBeforeChildAndRejectsCycles() {
        List<String> order = new ArrayList<>();
        registry.register("step", job -> {
            order.add(job.payload());
            return "ok";
        });

        JobResponse parent = rest.postForEntity(
                "/api/jobs",
                new SubmitJobRequest("step", "parent", 0, 0L, 0, null, null),
                JobResponse.class
        ).getBody();
        JobResponse child = rest.postForEntity(
                "/api/jobs",
                new SubmitJobRequest("step", "child", 10, 0L, 0, null, List.of(parent.id())),
                JobResponse.class
        ).getBody();

        assertThat(child.status()).isEqualTo(JobStatus.BLOCKED);

        // Even though child has higher priority, parent must run first
        ResponseEntity<String> cycle = rest.postForEntity(
                "/api/jobs/{id}/dependencies",
                new AddDependencyRequest(child.id()),
                String.class,
                parent.id()
        );
        assertThat(cycle.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        workerPool.runSinglePollCycle("w1");
        JobResponse childAfterParent = rest.getForObject("/api/jobs/{id}", JobResponse.class, child.id());
        assertThat(childAfterParent.status()).isEqualTo(JobStatus.PENDING);

        workerPool.runSinglePollCycle("w1");
        assertThat(order).containsExactly("parent", "child");
    }

    @Test
    void expiredLeaseIsReassignedAndStaleResultIsRejected() throws InterruptedException {
        JobResponse created = rest.postForEntity(
                "/api/jobs",
                new SubmitJobRequest("echo", "lease-test", 0, 0L, 2, null, null),
                JobResponse.class
        ).getBody();
        assertThat(created).isNotNull();

        // Simulate worker-1 claiming the job and then hanging/dying past leaseDurationMs (300ms)
        Job staleClaim = repository.claimNextJob("dead-worker", 150).orElseThrow();
        assertThat(staleClaim.fenceToken()).isEqualTo(1L);

        Thread.sleep(200);
        int reaped = reaper.reapExpiredLeases();
        assertThat(reaped).isEqualTo(1);

        // Wait past retry backoff (50ms) and let worker-2 claim and finish the job
        Thread.sleep(80);
        workerPool.runSinglePollCycle("healthy-worker");

        JobResponse completed = rest.getForObject("/api/jobs/{id}", JobResponse.class, created.id());
        assertThat(completed.status()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(completed.fenceToken()).isEqualTo(2L);

        // Now dead-worker wakes up and tries to commit its stale result with fenceToken=1 -> rejected!
        boolean staleAccepted = repository.markSucceededAndUnblockChildren(
                staleClaim.id(), staleClaim.fenceToken(), "stale-overwrite"
        );
        assertThat(staleAccepted).isFalse();

        JobResponse stillValid = rest.getForObject("/api/jobs/{id}", JobResponse.class, created.id());
        assertThat(stillValid.result()).isEqualTo("echo:lease-test");
    }
}

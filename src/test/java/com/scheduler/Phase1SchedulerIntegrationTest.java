package com.scheduler;

import com.scheduler.api.JobResponse;
import com.scheduler.api.SubmitJobRequest;
import com.scheduler.model.JobStatus;
import com.scheduler.worker.JobHandlerRegistry;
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
        properties = {"scheduler.worker-enabled=false"}
)
@Testcontainers
class Phase1SchedulerIntegrationTest {

    @Container
    @ServiceConnection
    @SuppressWarnings("resource")
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private WorkerPool workerPool;

    @Autowired
    private JobHandlerRegistry registry;

    @Autowired
    private JdbcClient jdbc;

    @BeforeEach
    void cleanDb() {
        jdbc.sql("TRUNCATE TABLE job_dependencies, jobs").update();
    }

    @Test
    void submitExecuteAndCheckJob() {
        ResponseEntity<JobResponse> created = rest.postForEntity(
                "/api/jobs",
                new SubmitJobRequest("echo", "hello", 0, 0L),
                JobResponse.class
        );
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getBody()).isNotNull();
        assertThat(created.getBody().status()).isEqualTo(JobStatus.PENDING);

        workerPool.runSinglePollCycle("test-worker");

        JobResponse fetched = rest.getForObject("/api/jobs/{id}", JobResponse.class, created.getBody().id());
        assertThat(fetched.status()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(fetched.result()).isEqualTo("echo:hello");
    }

    @Test
    void executesHigherPriorityFirst() {
        List<String> order = new ArrayList<>();
        registry.register("record", job -> {
            order.add(job.payload());
            return "ok";
        });

        rest.postForEntity("/api/jobs", new SubmitJobRequest("record", "low", 1, 0L), JobResponse.class);
        rest.postForEntity("/api/jobs", new SubmitJobRequest("record", "high", 10, 0L), JobResponse.class);

        workerPool.runSinglePollCycle("test-worker");
        workerPool.runSinglePollCycle("test-worker");

        assertThat(order).containsExactly("high", "low");
    }

    @Test
    void delayedJobStaysPendingUntilScheduledTime() throws InterruptedException {
        JobResponse delayed = rest.postForEntity(
                "/api/jobs",
                new SubmitJobRequest("echo", "later", 0, 1L),
                JobResponse.class
        ).getBody();
        assertThat(delayed).isNotNull();

        workerPool.runSinglePollCycle("test-worker");
        JobResponse stillPending = rest.getForObject("/api/jobs/{id}", JobResponse.class, delayed.id());
        assertThat(stillPending.status()).isEqualTo(JobStatus.PENDING);

        Thread.sleep(1150);
        workerPool.runSinglePollCycle("test-worker");

        JobResponse done = rest.getForObject("/api/jobs/{id}", JobResponse.class, delayed.id());
        assertThat(done.status()).isEqualTo(JobStatus.SUCCEEDED);
    }

    @Test
    void cancelPendingJobAndRejectCancelAfterCompletion() {
        JobResponse first = rest.postForEntity(
                "/api/jobs",
                new SubmitJobRequest("echo", "cancel-me", 0, 0L),
                JobResponse.class
        ).getBody();
        assertThat(first).isNotNull();

        ResponseEntity<JobResponse> cancelled = rest.postForEntity(
                "/api/jobs/{id}/cancel", null, JobResponse.class, first.id()
        );
        assertThat(cancelled.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(cancelled.getBody().status()).isEqualTo(JobStatus.CANCELLED);

        JobResponse second = rest.postForEntity(
                "/api/jobs",
                new SubmitJobRequest("echo", "finish-me", 0, 0L),
                JobResponse.class
        ).getBody();
        assertThat(second).isNotNull();
        workerPool.runSinglePollCycle("test-worker");

        ResponseEntity<String> conflict = rest.postForEntity(
                "/api/jobs/{id}/cancel", null, String.class, second.id()
        );
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
    }
}

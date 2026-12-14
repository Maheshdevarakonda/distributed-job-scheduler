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
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "scheduler.worker-enabled=true",
                "scheduler.worker-count=6",
                "scheduler.poll-interval-ms=20"
        }
)
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class Phase2ConcurrencyIntegrationTest {

    @Container
    @ServiceConnection
    @SuppressWarnings("resource")
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private JobHandlerRegistry registry;

    @Autowired
    private WorkerPool workerPool;

    @Autowired
    private JdbcClient jdbc;

    @BeforeEach
    void cleanDb() {
        jdbc.sql("TRUNCATE TABLE job_dependencies, jobs").update();
    }

    @Test
    void multipleWorkersNeverClaimSameJobTwice() throws Exception {
        int jobCount = 40;
        ConcurrentHashMap<UUID, AtomicInteger> executionCounts = new ConcurrentHashMap<>();
        CountDownLatch allDone = new CountDownLatch(jobCount);

        registry.register("count-once", job -> {
            Thread.sleep(15);
            executionCounts.computeIfAbsent(job.id(), k -> new AtomicInteger()).incrementAndGet();
            allDone.countDown();
            return "ok";
        });

        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < jobCount; i++) {
            JobResponse created = rest.postForEntity(
                    "/api/jobs",
                    new SubmitJobRequest("count-once", String.valueOf(i), i % 5, 0L),
                    JobResponse.class
            ).getBody();
            assertThat(created).isNotNull();
            ids.add(created.id());
        }

        assertThat(allDone.await(15, TimeUnit.SECONDS)).isTrue();

        // Wait briefly for DB status updates after handler returns
        Thread.sleep(200);

        for (UUID id : ids) {
            assertThat(executionCounts.get(id).get()).isEqualTo(1);
            JobResponse job = rest.getForObject("/api/jobs/{id}", JobResponse.class, id);
            assertThat(job.status()).isEqualTo(JobStatus.SUCCEEDED);
        }
        assertThat(workerPool.isRunning()).isTrue();
    }
}

package com.scheduler;

import com.scheduler.api.JobConflictException;
import com.scheduler.api.JobNotFoundException;
import com.scheduler.api.SubmitJobRequest;
import com.scheduler.config.SchedulerProperties;
import com.scheduler.model.Job;
import com.scheduler.model.JobStatus;
import com.scheduler.repository.JobRepository;
import com.scheduler.service.JobService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class JobServiceTest {

    @Mock
    private JobRepository repository;

    private JobService service;

    @BeforeEach
    void setUp() {
        SchedulerProperties props = new SchedulerProperties(100, true, 4, 10_000, 3_000, 2_000, 3, 1_000, 60_000, 10);
        service = new JobService(repository, props);
    }

    @Test
    void submitRejectsNegativeDelay() {
        var req = new SubmitJobRequest("echo", "hi", 1, -5L);
        assertThatThrownBy(() -> service.submit(req))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void submitAppliesDefaults() {
        UUID id = UUID.randomUUID();
        Job expected = sampleJob(id, JobStatus.PENDING);
        when(repository.insertIdempotent(any(UUID.class), eq("echo"), eq("{}"), eq(JobStatus.PENDING), eq(0), eq(0L), eq(3), isNull()))
                .thenReturn(Optional.of(expected));

        JobService.SubmitResult result = service.submit(new SubmitJobRequest("echo", null, null, null));
        assertThat(result.created()).isTrue();
        assertThat(result.job().status()).isEqualTo(JobStatus.PENDING);
    }

    @Test
    void submitReturnsExistingJobOnDuplicateIdempotencyKey() {
        UUID id = UUID.randomUUID();
        Job existing = sampleJob(id, JobStatus.PENDING);
        when(repository.insertIdempotent(any(), any(), any(), any(), anyInt(), anyLong(), anyInt(), eq("req-123")))
                .thenReturn(Optional.empty());
        when(repository.findByIdempotencyKey("req-123")).thenReturn(Optional.of(existing));

        var req = new SubmitJobRequest("echo", "hi", 0, 0L, 2, "req-123", null);
        JobService.SubmitResult result = service.submit(req);

        assertThat(result.created()).isFalse();
        assertThat(result.job().id()).isEqualTo(id);
    }

    @Test
    void addDependencyRejectsCycle() {
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        when(repository.findById(a)).thenReturn(Optional.of(sampleJob(a, JobStatus.BLOCKED)));
        when(repository.findById(b)).thenReturn(Optional.of(sampleJob(b, JobStatus.PENDING)));
        when(repository.findParentIds(b)).thenReturn(List.of(a));

        assertThatThrownBy(() -> service.addDependency(a, b))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cycle");
    }

    @Test
    void cancelThrowsConflictWhenAlreadySucceeded() {
        UUID id = UUID.randomUUID();
        when(repository.cancelPendingOrBlocked(id)).thenReturn(Optional.empty());
        when(repository.findById(id)).thenReturn(Optional.of(sampleJob(id, JobStatus.SUCCEEDED)));

        assertThatThrownBy(() -> service.cancel(id))
                .isInstanceOf(JobConflictException.class);
    }

    @Test
    void cancelThrowsNotFoundWhenMissing() {
        UUID id = UUID.randomUUID();
        when(repository.cancelPendingOrBlocked(id)).thenReturn(Optional.empty());
        when(repository.findById(id)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.cancel(id))
                .isInstanceOf(JobNotFoundException.class);
    }

    private static Job sampleJob(UUID id, JobStatus status) {
        Instant now = Instant.now();
        return new Job(id, "echo", "{}", status, 0, now, null, null, 0L, 0, 3, null, null, null, now, now);
    }
}

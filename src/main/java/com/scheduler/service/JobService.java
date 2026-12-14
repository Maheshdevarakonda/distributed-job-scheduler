package com.scheduler.service;

import com.scheduler.api.JobConflictException;
import com.scheduler.api.JobNotFoundException;
import com.scheduler.api.SubmitJobRequest;
import com.scheduler.config.SchedulerProperties;
import com.scheduler.model.Job;
import com.scheduler.model.JobStatus;
import com.scheduler.repository.JobRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class JobService {

    public record SubmitResult(Job job, boolean created) {
    }

    private final JobRepository repository;
    private final SchedulerProperties properties;

    public JobService(JobRepository repository, SchedulerProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    @Transactional
    public SubmitResult submit(SubmitJobRequest request) {
        int priority = request.priority() != null ? request.priority() : 0;
        long delaySeconds = request.delaySeconds() != null ? request.delaySeconds() : 0L;
        if (delaySeconds < 0) {
            throw new IllegalArgumentException("delaySeconds must be >= 0");
        }
        int maxRetries = request.maxRetries() != null ? request.maxRetries() : properties.defaultMaxRetries();
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be >= 0");
        }

        String payload = request.payload() != null ? request.payload() : "{}";
        String idempotencyKey = (request.idempotencyKey() != null && !request.idempotencyKey().isBlank())
                ? request.idempotencyKey().trim()
                : null;

        List<UUID> dependsOn = request.dependsOn() == null
                ? List.of()
                : request.dependsOn().stream().distinct().toList();

        JobStatus initialStatus = JobStatus.PENDING;
        if (!dependsOn.isEmpty()) {
            List<Job> parents = repository.findByIds(dependsOn);
            if (parents.size() != dependsOn.size()) {
                throw new IllegalArgumentException("One or more dependency job IDs do not exist");
            }
            boolean allParentsSucceeded = parents.stream().allMatch(p -> p.status() == JobStatus.SUCCEEDED);
            if (!allParentsSucceeded) {
                initialStatus = JobStatus.BLOCKED;
            }
        }

        UUID newId = UUID.randomUUID();
        Optional<Job> inserted = repository.insertIdempotent(
                newId, request.type(), payload, initialStatus, priority, delaySeconds, maxRetries, idempotencyKey
        );

        if (inserted.isEmpty()) {
            Job existing = repository.findByIdempotencyKey(idempotencyKey)
                    .orElseThrow(() -> new IllegalStateException("Idempotent job missing for key: " + idempotencyKey));
            return new SubmitResult(existing, false);
        }

        Job created = inserted.get();
        for (UUID parentId : dependsOn) {
            repository.addDependency(created.id(), parentId);
        }
        return new SubmitResult(created, true);
    }

    @Transactional
    public void addDependency(UUID jobId, UUID dependsOnJobId) {
        Job child = getJob(jobId);
        Job parent = getJob(dependsOnJobId);

        if (child.status() != JobStatus.PENDING && child.status() != JobStatus.BLOCKED) {
            throw new JobConflictException("Cannot add dependency to job in status " + child.status());
        }

        if (DagValidator.wouldCreateCycle(jobId, dependsOnJobId, repository::findParentIds)) {
            throw new IllegalArgumentException("Cycle detected in job dependency graph");
        }

        repository.addDependency(jobId, dependsOnJobId);
        if (parent.status() != JobStatus.SUCCEEDED) {
            repository.markBlockedIfPending(jobId);
        }
    }

    public Job getJob(UUID id) {
        return repository.findById(id)
                .orElseThrow(() -> new JobNotFoundException(id));
    }

    public List<Job> getDeadLetterJobs(int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 200));
        return repository.findDeadLetterJobs(safeLimit);
    }

    public Job cancel(UUID id) {
        Optional<Job> cancelled = repository.cancelPendingOrBlocked(id);
        if (cancelled.isPresent()) {
            return cancelled.get();
        }
        Job existing = repository.findById(id)
                .orElseThrow(() -> new JobNotFoundException(id));
        throw new JobConflictException("Cannot cancel job in status " + existing.status());
    }
}

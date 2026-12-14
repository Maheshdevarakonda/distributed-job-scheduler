package com.scheduler.api;

import com.scheduler.model.Job;
import com.scheduler.service.JobService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/jobs")
public class JobController {

    private final JobService jobService;

    public JobController(JobService jobService) {
        this.jobService = jobService;
    }

    @PostMapping
    public ResponseEntity<JobResponse> submit(@Valid @RequestBody SubmitJobRequest request) {
        JobService.SubmitResult result = jobService.submit(request);
        HttpStatus status = result.created() ? HttpStatus.CREATED : HttpStatus.OK;
        return ResponseEntity.status(status).body(JobResponse.from(result.job()));
    }

    @GetMapping("/{id}")
    public JobResponse getJob(@PathVariable UUID id) {
        return JobResponse.from(jobService.getJob(id));
    }

    @PostMapping("/{id}/cancel")
    public JobResponse cancel(@PathVariable UUID id) {
        return JobResponse.from(jobService.cancel(id));
    }

    @PostMapping("/{id}/dependencies")
    public ResponseEntity<Void> addDependency(
            @PathVariable UUID id,
            @Valid @RequestBody AddDependencyRequest request
    ) {
        jobService.addDependency(id, request.dependsOnJobId());
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/dlq")
    public List<JobResponse> getDeadLetterQueue(@RequestParam(defaultValue = "50") int limit) {
        return jobService.getDeadLetterJobs(limit).stream()
                .map(JobResponse::from)
                .toList();
    }
}

package com.jobqueue;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;

@RestController
@RequestMapping("/jobs")
class JobController {

    /**
     * runAt is optional: an ISO-8601 time with an offset, e.g. "2027-01-01T09:00:00Z". Absent or past means now.
     * priority is optional: -100..100, higher is claimed first, absent means 0 (normal).
     */
    record EnqueueRequest(@NotBlank @Size(max = 100) String type, JsonNode payload, OffsetDateTime runAt,
                          @Min(-100) @Max(100) Integer priority) {
        @AssertTrue(message = "payload must be a JSON object")
        boolean isPayloadAnObject() {
            return payload != null && payload.isObject(); // also rejects "payload": null
        }
    }

    record EnqueueResponse(UUID id, String status) {
    }

    private final JobQueue jobs;

    JobController(JobQueue jobs) {
        this.jobs = jobs;
    }

    /** 201 for a new job; 200 with the existing job when the Idempotency-Key was seen before with the same payload. */
    @PostMapping
    ResponseEntity<EnqueueResponse> enqueue(
            @RequestHeader(name = "Idempotency-Key", required = false) @Size(min = 1, max = 200) String idempotencyKey,
            @Valid @RequestBody EnqueueRequest request) {
        JobQueue.Enqueued job = jobs.enqueue(request.type(), request.payload(), idempotencyKey, request.runAt(),
                request.priority() == null ? 0 : request.priority());
        return ResponseEntity.status(job.created() ? HttpStatus.CREATED : HttpStatus.OK)
                .location(URI.create("/jobs/" + job.id()))
                .body(new EnqueueResponse(job.id(), job.status()));
    }

    /** 404 for an unknown id; a malformed id is a 400 from Spring's UUID conversion. */
    @GetMapping("/{id}")
    ResponseEntity<JobQueue.JobStatus> status(@PathVariable UUID id) {
        return ResponseEntity.of(jobs.find(id));
    }

    /** The dead-letter list, most recently failed first. */
    @GetMapping("/dead")
    List<JobQueue.JobStatus> dead(@RequestParam(defaultValue = "50") @Min(1) @Max(500) int limit) {
        return jobs.listDead(limit);
    }

    /** Replays a dead job: 200 with it back in the queue, 404 if unknown, 409 if it isn't dead. */
    // shortcut: no authentication on any endpoint yet; replay is an operator action and needs it before production
    @PostMapping("/{id}/replay")
    ResponseEntity<JobQueue.JobStatus> replay(@PathVariable UUID id) {
        return jobs.replay(id)
                .map(ResponseEntity::ok)
                .orElseGet(() -> jobs.find(id).isPresent()
                        ? ResponseEntity.status(HttpStatus.CONFLICT).build()
                        : ResponseEntity.notFound().build());
    }
}

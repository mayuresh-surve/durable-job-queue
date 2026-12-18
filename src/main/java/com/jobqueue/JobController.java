package com.jobqueue;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;

@RestController
@RequestMapping("/jobs")
class JobController {

    record EnqueueRequest(@NotBlank @Size(max = 100) String type, JsonNode payload) {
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

    @PostMapping
    ResponseEntity<EnqueueResponse> enqueue(@Valid @RequestBody EnqueueRequest request) {
        UUID id = jobs.enqueue(request.type(), request.payload());
        return ResponseEntity.created(URI.create("/jobs/" + id)).body(new EnqueueResponse(id, "queued"));
    }
}

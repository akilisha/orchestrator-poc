package io.orchestrator.examples.cd.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * SmokeTestNode runs smoke tests on new deployment before switching traffic.
 * Triggered by: image.deployed
 * Publishes: smoketest.passed
 */
public class SmokeTestNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(SmokeTestNode.class);

    @Override
    public String getType() {
        return "smoketest";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("image.deployed");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "smoketest.passed";
    }

    @Override
    protected String getFailureEventSubject() {
        return "smoketest.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            // Read deployment endpoint from KV
            String endpointKey = "workflows/" + task.getWorkflowId() + "/deployment-endpoint";
            String endpoint = context.getKeyValueStore().get(endpointKey, String.class)
                .orElseThrow(() -> new RuntimeException("Deployment endpoint not found in KV"));
            log.info("Read deployment endpoint from KV: {}", endpoint);

            log.info("Running smoke tests for task {} against endpoint {}",
                task.getId(), endpoint);
            Thread.sleep(1200); // Simulate smoke tests

            // In real implementation:
            // 1. HTTP health check (GET /health)
            // 2. Critical API endpoint tests
            // 3. Database connectivity check
            // 4. External service connectivity
            // 5. Basic functionality tests

            // Clean up consumed metadata
            context.getKeyValueStore().delete(endpointKey);
            log.info("Cleaned up KV metadata: {}", endpointKey);

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("tests_run", 25)
                .putMetadata("tests_passed", 25)
                .putMetadata("avg_response_time_ms", 45)
                .putMetadata("endpoint", endpoint)
                .build();

        } catch (Exception e) {
            long durationMs = Duration.between(start, Instant.now()).toMillis();
            return TaskResult.builder()
                .success(false)
                .errorMessage(e.getMessage())
                .durationMs(durationMs)
                .build();
        }
    }
}

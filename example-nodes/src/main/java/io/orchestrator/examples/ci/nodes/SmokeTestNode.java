package io.orchestrator.examples.ci.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * SmokeTestNode that runs smoke tests in response to jar.built events.
 * Runs in parallel with ScanJarNode to demonstrate parallel task execution.
 */
public class SmokeTestNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(SmokeTestNode.class);

    @Override
    public String getType() {
        return "smoketest";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("jar.built");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "smoketest.completed";
    }

    @Override
    protected String getFailureEventSubject() {
        return "smoketest.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            log.info("Running smoke tests for task {}", task.getId());
            Thread.sleep(1000); // Simulate smoke test time

            // In a real implementation, this would:
            // 1. Deploy to test environment
            // 2. Run basic health checks
            // 3. Test critical user flows
            // 4. Verify system integration points
            // 5. Collect smoke test results

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("test_output", "All smoke tests passed")
                .putMetadata("tests_run", 25)
                .putMetadata("tests_passed", 25)
                .putMetadata("critical_flows_verified", 5)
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

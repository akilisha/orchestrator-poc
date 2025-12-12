package io.orchestrator.examples.cd.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * TrafficSwitchNode performs manual traffic switch to new deployment.
 * Triggered by: smoketest.passed
 * Publishes: traffic.switched
 */
public class TrafficSwitchNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(TrafficSwitchNode.class);

    @Override
    public String getType() {
        return "traffic-switch";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("smoketest.passed");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "traffic.switched";
    }

    @Override
    protected String getFailureEventSubject() {
        return "traffic.switch.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            log.info("Smoke tests passed, ready to switch traffic for workflow {}",
                task.getWorkflowId());

            // Simulate manual approval/decision time (5 seconds)
            log.info("Simulating manual traffic switch decision (5 second delay)...");
            Thread.sleep(5000);

            log.info("Switching traffic to new deployment for task {}", task.getId());
            Thread.sleep(800); // Simulate traffic switch operation

            // In real implementation:
            // 1. Update load balancer configuration
            // 2. Gradually shift traffic (canary/blue-green)
            // 3. Monitor error rates and latency
            // 4. Rollback if issues detected
            // 5. Update DNS records if needed

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("switch_type", "blue-green")
                .putMetadata("old_version", "v1.2.2")
                .putMetadata("new_version", "v1.2.3")
                .putMetadata("traffic_percentage", 100)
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

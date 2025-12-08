package io.orchestrator.examples.cd.nodes;

import io.orchestrator.event.Event;
import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * MetricsNode is a background observer that measures and logs time spent on each node.
 * Subscribes to: ALL workflow events
 * Does NOT create tasks - just observes and measures
 */
public class MetricsNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(MetricsNode.class);

    // Track workflow start times for overall duration calculation
    private final Map<String, Instant> workflowStartTimes = new ConcurrentHashMap<>();
    private final Map<String, Long> totalDurationByStage = new ConcurrentHashMap<>();
    private final Map<String, Integer> eventCountByStage = new ConcurrentHashMap<>();

    @Override
    public String getType() {
        return "metrics";
    }

    @Override
    public List<String> getSubscriptions() {
        // Subscribe to ALL workflow events (success events only for metrics)
        return List.of(
            "git.release",  // Start event
            "release.info.read",
            "image.built",
            "config.retrieved",
            "image.deployed",
            "smoketest.passed",
            "traffic.switched"
        );
    }

    @Override
    protected String getSuccessEventSubject() {
        // Metrics node doesn't publish completion events
        return null;
    }

    @Override
    protected String getFailureEventSubject() {
        // Metrics node doesn't publish failure events
        return null;
    }

    /**
     * Override handleEvent to NOT create tasks - just measure and log metrics.
     */
    @Override
    protected void handleEvent(Event event) {
        String workflowId = event.getPayloadString("workflow_id");
        String subject = event.getSubject();
        Long durationMs = event.getPayload("duration_ms");

        // Track workflow start time
        if (subject.equals("git.release")) {
            workflowStartTimes.put(workflowId, Instant.now());
            log.info("📊 METRICS [workflow={}] Workflow started", workflowId);
        }

        // Record stage metrics
        if (durationMs != null) {
            totalDurationByStage.merge(subject, durationMs, Long::sum);
            eventCountByStage.merge(subject, 1, Integer::sum);

            long avgDuration = totalDurationByStage.get(subject) / eventCountByStage.get(subject);

            log.info("📊 METRICS [workflow={}] Stage: {} | Duration: {}ms | Avg: {}ms | Count: {}",
                workflowId,
                subject,
                durationMs,
                avgDuration,
                eventCountByStage.get(subject));
        }

        // Calculate total workflow time on completion
        if (subject.equals("traffic.switched") && workflowStartTimes.containsKey(workflowId)) {
            Instant startTime = workflowStartTimes.get(workflowId);
            long totalWorkflowMs = java.time.Duration.between(startTime, Instant.now()).toMillis();

            log.info("📊 METRICS [workflow={}] ✅ WORKFLOW COMPLETED | Total Duration: {}ms ({}s)",
                workflowId,
                totalWorkflowMs,
                totalWorkflowMs / 1000.0);

            // Print summary
            log.info("📊 METRICS [workflow={}] Summary:", workflowId);
            totalDurationByStage.forEach((stage, total) -> {
                int count = eventCountByStage.get(stage);
                log.info("  - {}: {}ms avg ({} executions)", stage, total / count, count);
            });

            workflowStartTimes.remove(workflowId);
        }

        // Acknowledge event without creating any tasks
        event.ack();
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        // MetricsNode never executes tasks
        throw new UnsupportedOperationException("MetricsNode is an observer and does not execute tasks");
    }
}

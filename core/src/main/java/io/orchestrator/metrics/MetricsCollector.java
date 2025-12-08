package io.orchestrator.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.orchestrator.node.NodeStatus;
import io.orchestrator.node.Task;
import io.orchestrator.node.TaskStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Collects and exposes metrics for the orchestrator.
 */
public class MetricsCollector {

    private static final Logger log = LoggerFactory.getLogger(MetricsCollector.class);

    private final MeterRegistry registry;

    public MetricsCollector(MeterRegistry registry) {
        this.registry = registry;
        initializeMetrics();
    }

    private void initializeMetrics() {
        // Node metrics
        registry.gauge("orchestrator.nodes.total", Tags.empty(), 0);

        // Task metrics
        registry.counter("orchestrator.tasks.total", Tags.of("status", "ready"));
        registry.counter("orchestrator.tasks.total", Tags.of("status", "running"));
        registry.counter("orchestrator.tasks.total", Tags.of("status", "completed"));
        registry.counter("orchestrator.tasks.total", Tags.of("status", "failed"));

        // Event metrics
        registry.counter("orchestrator.events.published");
        registry.counter("orchestrator.events.consumed");

        // Controller metrics
        registry.timer("orchestrator.controller.reconciliation.duration");

        log.info("Metrics initialized");
    }

    /**
     * Record node status change.
     */
    public void recordNodeStatus(String nodeType, NodeStatus status) {
        registry.gauge("orchestrator.nodes.total",
            Tags.of("type", nodeType, "status", status.name()), 1);
    }

    /**
     * Record task status change.
     */
    public void recordTaskStatus(Task task, TaskStatus oldStatus, TaskStatus newStatus) {
        registry.counter("orchestrator.tasks.total",
            Tags.of("type", task.getType(), "status", newStatus.name())).increment();
    }

    /**
     * Record task execution duration.
     */
    public void recordTaskDuration(Task task, long durationMs) {
        registry.timer("orchestrator.task.duration",
            Tags.of("type", task.getType(), "status", task.getStatus().name()))
            .record(durationMs, java.util.concurrent.TimeUnit.MILLISECONDS);
    }

    /**
     * Record event published.
     */
    public void recordEventPublished(String subject) {
        registry.counter("orchestrator.events.published",
            Tags.of("subject", subject)).increment();
    }

    /**
     * Record event consumed.
     */
    public void recordEventConsumed(String subject) {
        registry.counter("orchestrator.events.consumed",
            Tags.of("subject", subject)).increment();
    }

    /**
     * Record reconciliation loop duration.
     */
    public void recordReconciliationDuration(long durationMs) {
        registry.timer("orchestrator.controller.reconciliation.duration")
            .record(durationMs, java.util.concurrent.TimeUnit.MILLISECONDS);
    }

    /**
     * Record node heartbeat age.
     */
    public void recordNodeHeartbeatAge(String nodeId, long ageSeconds) {
        registry.gauge("orchestrator.node.heartbeat.age.seconds",
            Tags.of("node_id", nodeId), ageSeconds);
    }
}



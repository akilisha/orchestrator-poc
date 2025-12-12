package io.orchestrator.examples.cd.nodes;

import io.orchestrator.event.Event;
import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * TracingNode is a background observer that logs all workflow activities.
 * Subscribes to: ALL workflow events
 * Does NOT create tasks - just observes and logs
 */
public class TracingNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(TracingNode.class);

    @Override
    public String getType() {
        return "tracing";
    }

    @Override
    public List<String> getSubscriptions() {
        // Subscribe to ALL workflow events
        return List.of(
            "release.info.read", "release.failed",
            "image.built", "image.build.failed",
            "config.retrieved", "config.retrieval.failed",
            "image.deployed", "deployment.failed",
            "smoketest.passed", "smoketest.failed",
            "traffic.switched", "traffic.switch.failed"
        );
    }

    @Override
    protected String getSuccessEventSubject() {
        // Tracing node doesn't publish completion events
        return null;
    }

    @Override
    protected String getFailureEventSubject() {
        // Tracing node doesn't publish failure events
        return null;
    }

    /**
     * Override handleEvent to NOT create tasks - just observe and log.
     */
    @Override
    protected void handleEvent(Event event) {
        String workflowId = event.getPayloadString("workflow_id");
        String nodeId = event.getPayloadString("node_id");
        Long durationMs = event.getPayload("duration_ms");

        log.info("🔍 TRACE [workflow={}] Event: {} | Node: {} | Duration: {}ms",
            workflowId,
            event.getSubject(),
            nodeId != null ? nodeId : "N/A",
            durationMs != null ? durationMs : "N/A");

        // Acknowledge event without creating any tasks
        event.ack();
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        // TracingNode never executes tasks
        throw new UnsupportedOperationException("TracingNode is an observer and does not execute tasks");
    }
}

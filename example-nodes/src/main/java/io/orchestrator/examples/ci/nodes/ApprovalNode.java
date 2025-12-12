package io.orchestrator.examples.ci.nodes;

import io.orchestrator.event.Event;
import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.StructuredTaskScope;

/**
 * ApprovalNode coordinates parallel scan.completed and smoketest.completed events.
 *
 * This node demonstrates the join pattern using:
 * - BlockingQueue to collect events from multiple sources
 * - Structured concurrency to await both events in parallel
 * - Manual approval logic (currently auto-approves if no failures)
 *
 * Workflow: scan.completed + smoketest.completed → approval → publish
 */
public class ApprovalNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(ApprovalNode.class);

    private final BlockingQueue<Event> eventQueue = new LinkedBlockingQueue<>();

    @Override
    public String getType() {
        return "approval";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("scan.completed", "smoketest.completed");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "approval.granted";
    }

    @Override
    protected String getFailureEventSubject() {
        return "approval.denied";
    }

    // Track workflows currently being processed (in-memory, not KV)
    private final java.util.concurrent.ConcurrentHashMap<String, Boolean> processingWorkflows = new java.util.concurrent.ConcurrentHashMap<>();

    @Override
    protected void handleEvent(Event event) {
        log.debug("{} {} received event {}", getType(), context.getNodeId(), event.getId());

        String workflowId = event.getPayloadString("workflow_id");
        if (workflowId == null) {
            log.warn("Event {} missing workflow_id, ignoring", event.getId());
            event.ack();
            return;
        }

        // Add event to queue for parallel processing
        try {
            eventQueue.put(event);
            log.debug("Event {} queued for workflow {}, queue size: {}",
                event.getId(), workflowId, eventQueue.size());

            // Check if we're already processing this workflow (use in-memory tracking, not KV)
            if (processingWorkflows.putIfAbsent(workflowId, Boolean.TRUE) == null) {
                // First event for this workflow, create ephemeral task and execute
                String taskId = "approval-" + workflowId;
                Task task = Task.builder()
                    .id(taskId)
                    .workflowId(workflowId)
                    .type(getType())
                    .status(TaskStatus.RUNNING)
                    .createdAt(Instant.now())
                    .maxRetries(3)
                    .build();

                log.info("Created ephemeral approval task {} for workflow {}", taskId, workflowId);
                executeTask(task);
            }

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Interrupted while queuing event", e);
            event.ack();
        }
    }

    /**
     * Execute the approval task.
     */
    private void executeTask(Task task) {
        status = NodeStatus.BUSY;
        lastExecutionTime = Instant.now();
        totalTasks.incrementAndGet();

        try {
            TaskResult result = doExecute(task);

            String eventSubject = result.success() ?
                getSuccessEventSubject() : getFailureEventSubject();

            Event completionEvent = Event.builder()
                .subject(eventSubject)
                .putPayload("workflow_id", task.getWorkflowId())
                .putPayload("duration_ms", result.durationMs())
                .putPayload("node_id", context.getNodeId())
                .build();

            context.getEventBus().publish(completionEvent);

            if (result.success()) {
                successfulTasks.incrementAndGet();
            } else {
                failedTasks.incrementAndGet();
            }
            totalExecutionTimeMs.addAndGet(result.durationMs());

            log.info("Task {} {} in {}ms",
                task.getId(),
                result.success() ? "completed" : "failed",
                result.durationMs());

        } catch (Exception e) {
            log.error("Error executing task {}", task.getId(), e);

            Event failureEvent = Event.builder()
                .subject(getFailureEventSubject())
                .putPayload("workflow_id", task.getWorkflowId())
                .putPayload("error_message", e.getMessage())
                .build();
            context.getEventBus().publish(failureEvent);

            failedTasks.incrementAndGet();

        } finally {
            // Clean up workflow tracking
            processingWorkflows.remove(task.getWorkflowId());
            status = NodeStatus.IDLE;
        }
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            log.info("Waiting for both scan.completed and smoketest.completed events for workflow {}",
                task.getWorkflowId());

            // Use structured concurrency to await both events
            try (var scope = new StructuredTaskScope.ShutdownOnFailure()) {

                // Fork subtask to wait for scan.completed
                var scanFuture = scope.fork(() -> waitForEvent("scan.completed", task.getWorkflowId()));

                // Fork subtask to wait for smoketest.completed
                var smoketestFuture = scope.fork(() -> waitForEvent("smoketest.completed", task.getWorkflowId()));

                // Wait for both to complete
                scope.join();
                scope.throwIfFailed();

                Event scanEvent = scanFuture.get();
                Event smoketestEvent = smoketestFuture.get();

                log.info("Both events received: scan={}, smoketest={}",
                    scanEvent.getId(), smoketestEvent.getId());

                // Simulate 3-second manual approval delay
                log.info("Simulating manual approval for workflow {} (3 second delay)...",
                    task.getWorkflowId());
                Thread.sleep(3000);
                log.info("Approval granted for workflow {}", task.getWorkflowId());

                // Acknowledge events
                scanEvent.ack();
                smoketestEvent.ack();

                long durationMs = Duration.between(start, Instant.now()).toMillis();

                return TaskResult.builder()
                    .success(true)
                    .durationMs(durationMs)
                    .putMetadata("approval_status", "approved")
                    .build();

            }

        } catch (Exception e) {
            long durationMs = Duration.between(start, Instant.now()).toMillis();
            return TaskResult.builder()
                .success(false)
                .errorMessage(e.getMessage())
                .durationMs(durationMs)
                .build();
        }
    }

    /**
     * Wait for a specific event type for the given workflow.
     * Polls the event queue until matching event is found.
     */
    private Event waitForEvent(String eventSubject, String workflowId) throws InterruptedException {
        log.debug("Waiting for event subject: {}, workflow: {}", eventSubject, workflowId);

        while (true) {
            Event event = eventQueue.take(); // Blocks until event available

            String eventWorkflowId = event.getPayloadString("workflow_id");

            if (event.getSubject().equals(eventSubject) && workflowId.equals(eventWorkflowId)) {
                log.debug("Found matching event: {} for workflow {}", eventSubject, workflowId);
                return event;
            } else {
                // Not the event we're looking for, put it back for other tasks
                log.debug("Event {} (subject={}, workflow={}) doesn't match, requeueing",
                    event.getId(), event.getSubject(), eventWorkflowId);
                eventQueue.put(event);

                // Yield to avoid tight loop if queue only has mismatched events
                Thread.sleep(100);
            }
        }
    }

}

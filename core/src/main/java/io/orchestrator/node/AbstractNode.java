package io.orchestrator.node;

import io.orchestrator.config.NodeConfig;
import io.orchestrator.event.Event;
import io.orchestrator.event.EventBus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Abstract base class for Node implementations that provides common functionality.
 * <p>
 * This class handles:
 * - Event loop management with heartbeat and shutdown
 * - Task claiming and execution flow
 * - Retry logic with exponential backoff
 * - Statistics tracking
 * - Status management
 * - Event publishing
 * <p>
 * Subclasses only need to provide:
 * - getType() - node type identifier
 * - getSubscriptions() - event subjects to subscribe to
 * - doExecute(Task) - actual task execution logic
 * - getSuccessEventSubject() - event to publish on success
 * - getFailureEventSubject() - event to publish on failure
 */
public abstract class AbstractNode implements Node {

    private final Logger log = LoggerFactory.getLogger(getClass());

    protected NodeContext context;
    protected volatile boolean running;
    protected volatile NodeStatus status = NodeStatus.INITIALIZING;

    // Statistics tracking
    protected final AtomicInteger totalTasks = new AtomicInteger(0);
    protected final AtomicInteger successfulTasks = new AtomicInteger(0);
    protected final AtomicInteger failedTasks = new AtomicInteger(0);
    protected final AtomicLong totalExecutionTimeMs = new AtomicLong(0);
    protected volatile Instant lastExecutionTime = null;

    @Override
    public void initialize(NodeContext context) throws NodeInitializationException {
        this.context = context;
        this.running = true;
        this.status = NodeStatus.IDLE;

        log.info("{} {} initialized", getType(), context.getNodeId());
    }

    @Override
    public void run() {
        log.info("{} {} starting event loop", getType(), context.getNodeId());

        try {
            // Subscribe to all configured event subjects
            EventBus.Subscription[] subscriptions = getSubscriptions().stream()
                .map(subject -> context.getEventBus().subscribe(subject, this::handleEvent))
                .toArray(EventBus.Subscription[]::new);

            // Main event loop
            while (running) {
                try {
                    // Update heartbeat periodically
                    context.heartbeat();

                    // Check for shutdown signal
                    if (context.isShutdownRequested()) {
                        log.info("Shutdown requested for {}", context.getNodeId());
                        break;
                    }

                    // Sleep briefly to avoid tight loop
                    Thread.sleep(Duration.ofSeconds(1));

                } catch (InterruptedException e) {
                    log.info("{} {} interrupted", getType(), context.getNodeId());
                    Thread.currentThread().interrupt();
                    break;
                }
            }

            // Unsubscribe from all events
            for (EventBus.Subscription subscription : subscriptions) {
                subscription.unsubscribe();
            }

        } catch (Exception e) {
            log.error("Error in {} event loop", getType(), e);
        } finally {
            status = NodeStatus.TERMINATING;
            log.info("{} {} exiting", getType(), context.getNodeId());
        }
    }

    /**
     * Handle incoming event.
     * This method implements the standard task claiming and execution flow.
     *
     * Supports two modes:
     * 1. Event with task_id: claim existing task
     * 2. Event with workflow_id: create new task, claim it, execute it
     */
    protected void handleEvent(Event event) {
        log.debug("{} {} received event {}", getType(), context.getNodeId(), event.getId());

        String taskId = event.getPayloadString("task_id");
        String workflowId = event.getPayloadString("workflow_id");

        if (taskId == null && workflowId == null) {
            log.warn("Event {} missing both task_id and workflow_id, ignoring", event.getId());
            event.ack();
            return;
        }

        // Mode 1: Task ID provided - claim existing task
        if (taskId != null) {
            claimAndExecuteExistingTask(event, taskId);
            return;
        }

        // Mode 2: Only workflow ID provided - create task, claim it, execute it
        createAndExecuteTask(event, workflowId);
    }

    /**
     * Claim and execute an existing task (original behavior).
     */
    private void claimAndExecuteExistingTask(Event event, String taskId) {
        // Peek at the task to check type before claiming
        Optional<Task> peekTaskOpt = context.getKeyValueStore().get("tasks/" + taskId, Task.class);
        if (peekTaskOpt.isEmpty()) {
            log.debug("Task {} not found, ignoring", taskId);
            event.ack();
            return;
        }

        Task peekTask = peekTaskOpt.get();

        // Only attempt to claim if task type matches node type
        if (!peekTask.getType().equals(getType())) {
            log.debug("Task {} type '{}' does not match node type '{}', skipping",
                taskId, peekTask.getType(), getType());
            event.ack();
            return;
        }

        // Attempt to claim task atomically
        Optional<Task> taskOpt = context.claimTask(taskId);

        if (taskOpt.isEmpty()) {
            // Another node claimed it, acknowledge and continue
            log.debug("Task {} already claimed", taskId);
            event.ack();
            return;
        }

        Task task = taskOpt.get();

        log.info("{} {} claimed task {}", getType(), context.getNodeId(), taskId);

        // Update status to BUSY
        status = NodeStatus.BUSY;
        lastExecutionTime = Instant.now();
        totalTasks.incrementAndGet();

        try {
            // Execute task with retry logic
            TaskResult result = executeWithRetry(task);

            // Publish completion event (only workflow_id, so downstream nodes create their own tasks)
            String eventSubject = result.success() ?
                getSuccessEventSubject() : getFailureEventSubject();

            Event completionEvent = Event.builder()
                .subject(eventSubject)
                .putPayload("workflow_id", task.getWorkflowId())
                .putPayload("duration_ms", result.durationMs())
                .putPayload("node_id", context.getNodeId())
                .build();

            context.getEventBus().publish(completionEvent);

            // Update statistics
            if (result.success()) {
                successfulTasks.incrementAndGet();
            } else {
                failedTasks.incrementAndGet();
            }
            totalExecutionTimeMs.addAndGet(result.durationMs());

            log.info("Task {} {} in {}ms",
                taskId,
                result.success() ? "completed" : "failed",
                result.durationMs());

        } catch (Exception e) {
            log.error("Error executing task {}", taskId, e);

            // Publish failure event
            Event failureEvent = Event.builder()
                .subject(getFailureEventSubject())
                .putPayload("workflow_id", task.getWorkflowId())
                .putPayload("error_message", e.getMessage())
                .build();
            context.getEventBus().publish(failureEvent);

            failedTasks.incrementAndGet();

        } finally {
            // Acknowledge event
            event.ack();

            // Back to idle
            status = NodeStatus.IDLE;
        }
    }

    /**
     * Create a new task triggered by event and execute it (event-driven behavior).
     * Tasks are ephemeral - not stored in KV. Only workflow metadata/artifact paths go in KV.
     */
    private void createAndExecuteTask(Event event, String workflowId) {
        // Generate task ID
        String taskId = getType() + "-" + workflowId + "-" + System.nanoTime();

        log.debug("Creating task {} for workflow {} triggered by event {}",
            taskId, workflowId, event.getSubject());

        // Create ephemeral task (not stored in KV)
        // Use default retry policy if no config provided
        NodeConfig nodeConfig = context.getConfig();
        int maxRetries = nodeConfig != null ?
            nodeConfig.retryPolicy().maxAttempts() :
            NodeConfig.RetryPolicy.defaultPolicy().maxAttempts();

        Task task = Task.builder()
            .id(taskId)
            .workflowId(workflowId)
            .type(getType())
            .status(TaskStatus.RUNNING)  // Directly to RUNNING since we're executing immediately
            .createdAt(Instant.now())
            .maxRetries(maxRetries)
            .build();

        log.info("{} {} executing task {}", getType(), context.getNodeId(), taskId);

        // Update status to BUSY
        status = NodeStatus.BUSY;
        lastExecutionTime = Instant.now();
        totalTasks.incrementAndGet();

        try {
            // Execute task with retry logic
            TaskResult result = executeWithRetry(task);

            // Publish completion event (only workflow_id, so downstream nodes create their own tasks)
            String eventSubject = result.success() ?
                getSuccessEventSubject() : getFailureEventSubject();

            Event completionEvent = Event.builder()
                .subject(eventSubject)
                .putPayload("workflow_id", workflowId)
                .putPayload("duration_ms", result.durationMs())
                .putPayload("node_id", context.getNodeId())
                .build();

            context.getEventBus().publish(completionEvent);

            // Update statistics
            if (result.success()) {
                successfulTasks.incrementAndGet();
            } else {
                failedTasks.incrementAndGet();
            }
            totalExecutionTimeMs.addAndGet(result.durationMs());

            log.info("Task {} {} in {}ms",
                taskId,
                result.success() ? "completed" : "failed",
                result.durationMs());

        } catch (Exception e) {
            log.error("Error executing task {}", taskId, e);

            // Publish failure event
            Event failureEvent = Event.builder()
                .subject(getFailureEventSubject())
                .putPayload("workflow_id", workflowId)
                .putPayload("error_message", e.getMessage())
                .build();
            context.getEventBus().publish(failureEvent);

            failedTasks.incrementAndGet();

        } finally {
            // Acknowledge event
            event.ack();

            // Back to idle
            status = NodeStatus.IDLE;
        }
    }

    /**
     * Execute task with retry logic.
     */
    protected TaskResult executeWithRetry(Task task) throws Exception {
        NodeConfig nodeConfig = context.getConfig();
        NodeConfig.RetryPolicy policyConfig = nodeConfig != null ?
            nodeConfig.retryPolicy() :
            NodeConfig.RetryPolicy.defaultPolicy();

        RetryPolicy retryPolicy = new RetryPolicy(policyConfig);
        int maxAttempts = retryPolicy.getMaxAttempts();

        Exception lastException = null;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                log.info("{} attempt {}/{} for task {}",
                    getType(), attempt, maxAttempts, task.getId());

                // Execute actual work (implemented by subclass)
                return doExecute(task);

            } catch (Exception e) {
                lastException = e;
                log.warn("{} attempt {}/{} failed: {}",
                    getType(), attempt, maxAttempts, e.getMessage());

                if (retryPolicy.shouldRetry(attempt)) {
                    retryPolicy.sleep(attempt);
                }
            }
        }

        // All retries exhausted
        throw new RuntimeException(getType() + " failed after " + maxAttempts +
            " attempts", lastException);
    }

    @Override
    public void shutdown() {
        log.info("Shutdown requested for {} {}",
            getType(), context != null ? context.getNodeId() : "uninitialized");
        running = false;
    }

    @Override
    public void close() {
        log.info("Closing {} {}",
            getType(), context != null ? context.getNodeId() : "uninitialized");
        status = NodeStatus.TERMINATED;
    }

    @Override
    public NodeStatus getStatus() {
        return status;
    }

    @Override
    public NodeStatistics getStatistics() {
        return NodeStatistics.builder()
            .totalTasks(totalTasks.get())
            .successfulTasks(successfulTasks.get())
            .failedTasks(failedTasks.get())
            .averageDurationMs(
                totalTasks.get() > 0 ?
                    totalExecutionTimeMs.get() / totalTasks.get() : 0)
            .lastExecutionTime(lastExecutionTime)
            .build();
    }

    /**
     * Execute the actual task logic.
     * Subclasses must implement this to provide domain-specific behavior.
     *
     * @param task the task to execute
     * @return the task execution result
     * @throws Exception if execution fails
     */
    protected abstract TaskResult doExecute(Task task) throws Exception;

    /**
     * Get the event subject to publish when task execution succeeds.
     *
     * @return the success event subject (e.g., "build.completed", "tests.passed")
     */
    protected abstract String getSuccessEventSubject();

    /**
     * Get the event subject to publish when task execution fails.
     *
     * @return the failure event subject (e.g., "build.failed", "tests.failed")
     */
    protected abstract String getFailureEventSubject();
}

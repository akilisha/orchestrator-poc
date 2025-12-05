package io.orchestrator.examples.nodes;

import io.orchestrator.event.Event;
import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Example BuildNode that executes builds in response to git.pushed events.
 * This is a simplified implementation for demonstration purposes.
 */
public class BuildNode implements Node {
    
    private static final Logger log = LoggerFactory.getLogger(BuildNode.class);
    
    private NodeContext context;
    private volatile boolean running;
    private volatile NodeStatus status = NodeStatus.INITIALIZING;
    
    // Statistics
    private final AtomicInteger totalBuilds = new AtomicInteger(0);
    private final AtomicInteger successfulBuilds = new AtomicInteger(0);
    private final AtomicInteger failedBuilds = new AtomicInteger(0);
    private final AtomicLong totalBuildTimeMs = new AtomicLong(0);
    private volatile Instant lastBuildTime = null;
    
    @Override
    public String getType() {
        return "build";
    }
    
    @Override
    public List<String> getSubscriptions() {
        return List.of("git.pushed");
    }
    
    @Override
    public void initialize(NodeContext context) throws NodeInitializationException {
        this.context = context;
        this.running = true;
        this.status = NodeStatus.IDLE;
        
        log.info("BuildNode {} initialized", context.getNodeId());
    }
    
    @Override
    public void run() {
        log.info("BuildNode {} starting event loop", context.getNodeId());
        
        try {
            // Subscribe to git.pushed events
            EventBus.Subscription subscription = context.getEventBus()
                .subscribe("git.pushed", this::handleEvent);
            
            // Main event loop
            while (running) {
                try {
                    // Update heartbeat every 10 seconds
                    context.heartbeat();
                    
                    // Check for shutdown signal
                    if (context.isShutdownRequested()) {
                        log.info("Shutdown requested for {}", context.getNodeId());
                        break;
                    }
                    
                    // Sleep briefly to avoid tight loop
                    Thread.sleep(Duration.ofSeconds(1));
                    
                } catch (InterruptedException e) {
                    log.info("BuildNode {} interrupted", context.getNodeId());
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            
            // Unsubscribe
            subscription.unsubscribe();
            
        } catch (Exception e) {
            log.error("Error in BuildNode event loop", e);
        } finally {
            status = NodeStatus.TERMINATING;
            log.info("BuildNode {} exiting", context.getNodeId());
        }
    }
    
    /**
     * Handle incoming git.pushed event.
     */
    private void handleEvent(Event event) {
        log.debug("BuildNode {} received event {}", context.getNodeId(), event.getId());
        
        // Extract task ID from event
        String taskId = event.getPayloadString("task_id");
        if (taskId == null) {
            log.warn("Event {} missing task_id, ignoring", event.getId());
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
        log.info("BuildNode {} claimed task {}", context.getNodeId(), taskId);
        
        // Update status to BUSY
        status = NodeStatus.BUSY;
        lastBuildTime = Instant.now();
        totalBuilds.incrementAndGet();
        
        try {
            // Execute build with retry logic
            TaskResult result = executeWithRetry(task);
            
            // Update task status
            TaskStatus finalStatus = result.isSuccess() ? 
                TaskStatus.COMPLETED : TaskStatus.FAILED;
            context.updateTaskStatus(taskId, finalStatus, result);
            
            // Publish completion event
            String eventSubject = result.isSuccess() ? 
                "build.completed" : "build.failed";
            
            Event completionEvent = Event.builder()
                .subject(eventSubject)
                .putPayload("task_id", taskId)
                .putPayload("workflow_id", task.getWorkflowId())
                .putPayload("duration_ms", result.getDurationMs())
                .putPayload("node_id", context.getNodeId())
                .build();
            
            context.getEventBus().publish(completionEvent);
            
            // Update statistics
            if (result.isSuccess()) {
                successfulBuilds.incrementAndGet();
            } else {
                failedBuilds.incrementAndGet();
            }
            totalBuildTimeMs.addAndGet(result.getDurationMs());
            
            log.info("Task {} {} in {}ms", 
                taskId, 
                result.isSuccess() ? "completed" : "failed",
                result.getDurationMs());
            
        } catch (Exception e) {
            log.error("Error executing task {}", taskId, e);
            
            // Mark task as failed
            TaskResult failureResult = TaskResult.failure(e.getMessage());
            context.updateTaskStatus(taskId, TaskStatus.FAILED, failureResult);
            
            // Publish failure event
            Event failureEvent = Event.builder()
                .subject("build.failed")
                .putPayload("task_id", taskId)
                .putPayload("error_message", e.getMessage())
                .build();
            context.getEventBus().publish(failureEvent);
            
            failedBuilds.incrementAndGet();
            
        } finally {
            // Acknowledge event
            event.ack();
            
            // Back to idle
            status = NodeStatus.IDLE;
        }
    }
    
    /**
     * Execute build task with retry logic.
     */
    private TaskResult executeWithRetry(Task task) throws Exception {
        RetryPolicy retryPolicy = new RetryPolicy(context.getConfig().getRetryPolicy());
        int maxAttempts = retryPolicy.getMaxAttempts();
        
        Exception lastException = null;
        
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                log.info("Build attempt {}/{} for task {}", 
                    attempt, maxAttempts, task.getId());
                
                // Execute actual build
                return executeBuild(task);
                
            } catch (Exception e) {
                lastException = e;
                log.warn("Build attempt {}/{} failed: {}", 
                    attempt, maxAttempts, e.getMessage());
                
                if (retryPolicy.shouldRetry(attempt)) {
                    retryPolicy.sleep(attempt);
                }
            }
        }
        
        // All retries exhausted
        throw new RuntimeException("Build failed after " + maxAttempts + 
            " attempts", lastException);
    }
    
    /**
     * Execute the actual build process.
     * This is a simplified implementation - in production, this would
     * clone repositories, run Maven/Gradle builds, etc.
     */
    private TaskResult executeBuild(Task task) throws Exception {
        Instant start = Instant.now();
        
        try {
            // Simulate build work
            log.info("Building task {}", task.getId());
            Thread.sleep(1000); // Simulate build time
            
            // In a real implementation, this would:
            // 1. Get source artifact (git repository URL)
            // 2. Clone repository
            // 3. Run build command (Maven, Gradle, etc.)
            // 4. Upload build artifacts
            // 5. Store artifact metadata
            
            long durationMs = Duration.between(start, Instant.now()).toMillis();
            
            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("build_output", "Build completed successfully")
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
    
    @Override
    public void shutdown() {
        log.info("Shutdown requested for BuildNode {}", 
            context != null ? context.getNodeId() : "uninitialized");
        running = false;
    }
    
    @Override
    public void close() {
        log.info("Closing BuildNode {}", 
            context != null ? context.getNodeId() : "uninitialized");
        status = NodeStatus.TERMINATED;
    }
    
    @Override
    public NodeStatus getStatus() {
        return status;
    }
    
    @Override
    public NodeStatistics getStatistics() {
        return NodeStatistics.builder()
            .totalTasks(totalBuilds.get())
            .successfulTasks(successfulBuilds.get())
            .failedTasks(failedBuilds.get())
            .averageDurationMs(
                totalBuilds.get() > 0 ? 
                    totalBuildTimeMs.get() / totalBuilds.get() : 0)
            .lastExecutionTime(lastBuildTime)
            .build();
    }
    
}


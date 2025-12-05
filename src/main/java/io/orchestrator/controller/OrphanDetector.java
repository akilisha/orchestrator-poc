package io.orchestrator.controller;

import io.orchestrator.event.Event;
import io.orchestrator.event.EventBus;
import io.orchestrator.node.NodeRegistry;
import io.orchestrator.node.Task;
import io.orchestrator.node.TaskStatus;
import io.orchestrator.storage.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Detects and recovers orphaned tasks (tasks assigned to dead nodes).
 */
public record OrphanDetector(NodeRegistry nodeRegistry, KeyValueStore keyValueStore, EventBus eventBus,
                             Duration heartbeatTimeout) {

    private static final Logger log = LoggerFactory.getLogger(OrphanDetector.class);

    /**
     * Detect orphaned tasks and republish their events for reassignment.
     */
    public void detectAndRecoverOrphans() {
        List<String> orphanedTasks = findOrphanedTasks();

        if (orphanedTasks.isEmpty()) {
            return;
        }

        log.info("Found {} orphaned tasks", orphanedTasks.size());

        int recovered = 0;
        for (String taskId : orphanedTasks) {
            if (recoverOrphanedTask(taskId)) {
                recovered++;
            }
        }

        log.info("Recovered {} orphaned tasks", recovered);
    }

    /**
     * Find all tasks that are assigned to dead nodes.
     */
    private List<String> findOrphanedTasks() {
        List<String> orphaned = new ArrayList<>();

        // In a full implementation, we would query KV store for all tasks with status=RUNNING
        // For now, this is a placeholder that demonstrates the concept
        // TODO: Implement KV store query for all running tasks

        // Example: Check a known task pattern
        // This would be replaced with a proper query mechanism
        log.debug("Scanning for orphaned tasks...");

        return orphaned;
    }

    /**
     * Recover a single orphaned task by republishing its event.
     */
    private boolean recoverOrphanedTask(String taskId) {
        try {
            // Get task from KV store
            Optional<Task> taskOpt = keyValueStore.get("tasks/" + taskId, Task.class);
            if (taskOpt.isEmpty()) {
                log.warn("Task {} not found during orphan recovery", taskId);
                return false;
            }

            Task task = taskOpt.get();

            // Check if assigned node is still alive
            if (task.getAssignedTo() != null) {
                if (nodeRegistry.hasNode(task.getAssignedTo())) {
                    // Check if node is stale
                    NodeRegistry.NodeInfo nodeInfo = nodeRegistry.getAllNodes().stream()
                            .filter(n -> n.getNodeId().equals(task.getAssignedTo()))
                            .findFirst()
                            .orElse(null);

                    if (nodeInfo != null && !nodeInfo.isStale(Instant.now(), heartbeatTimeout)) {
                        // Node is alive, not an orphan
                        return false;
                    }
                }
            }

            // Reset task to READY state
            Task resetTask = Task.builder()
                    .id(task.getId())
                    .workflowId(task.getWorkflowId())
                    .type(task.getType())
                    .status(TaskStatus.READY)
                    .assignedTo(null) // Clear assignment
                    .createdAt(task.getCreatedAt())
                    .retryCount(task.getRetryCount())
                    .maxRetries(task.getMaxRetries())
                    .build();

            // Add input artifacts back
            for (String artifactId : task.getInputArtifacts()) {
                resetTask.getInputArtifacts().add(artifactId);
            }

            keyValueStore.put(String.format("tasks/%s", taskId), resetTask);

            // Republish event to trigger reassignment
            // Determine event subject based on task type or workflow state
            String eventSubject = determineEventSubject(task);

            Event recoveryEvent = Event.builder()
                    .subject(eventSubject)
                    .putPayload("task_id", taskId)
                    .putPayload("workflow_id", task.getWorkflowId())
                    .putPayload("recovery", true)
                    .build();

            eventBus.publish(recoveryEvent);

            log.info("Recovered orphaned task {} by republishing event {}", taskId, eventSubject);
            return true;

        } catch (Exception e) {
            log.error("Error recovering orphaned task {}", taskId, e);
            return false;
        }
    }

    /**
     * Determine the event subject to republish for task recovery.
     * In a full implementation, this would query workflow state.
     */
    private String determineEventSubject(Task task) {
        // Simple heuristic: based on task type
        // In production, this would be more sophisticated
        return switch (task.getType()) {
            case "build" -> "git.pushed";
            case "test" -> "build.completed";
            case "deploy" -> "tests.passed";
            default -> "workflow.retry";
        };
    }
}


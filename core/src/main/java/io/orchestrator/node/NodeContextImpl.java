package io.orchestrator.node;

import io.orchestrator.config.NodeConfig;
import io.orchestrator.event.EventBus;
import io.orchestrator.storage.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Default implementation of NodeContext.
 */
public class NodeContextImpl implements NodeContext {

    private static final Logger log = LoggerFactory.getLogger(NodeContextImpl.class);

    private final String nodeId;
    private final EventBus eventBus;
    private final KeyValueStore keyValueStore;
    private final NodeConfig config;
    private final AtomicBoolean shutdownRequested = new AtomicBoolean(false);

    public NodeContextImpl(String nodeId, EventBus eventBus,
                          KeyValueStore keyValueStore, NodeConfig config) {
        this.nodeId = nodeId;
        this.eventBus = eventBus;
        this.keyValueStore = keyValueStore;
        this.config = config;
    }

    @Override
    public String getNodeId() {
        return nodeId;
    }

    @Override
    public EventBus getEventBus() {
        return eventBus;
    }

    @Override
    public KeyValueStore getKeyValueStore() {
        return keyValueStore;
    }

    @Override
    public NodeConfig getConfig() {
        return config;
    }

    @Override
    public boolean isShutdownRequested() {
        return shutdownRequested.get();
    }

    public void requestShutdown() {
        shutdownRequested.set(true);
    }

    @Override
    public void heartbeat() {
        try {
            String key = StringTemplate.STR."nodes/\{nodeId}/heartbeat";
            keyValueStore.put(key, Instant.now());
        } catch (Exception e) {
            log.error("Error updating heartbeat for node {}", nodeId, e);
        }
    }

    @Override
    public Optional<Artifact> getArtifact(String artifactId) {
        try {
            String key = StringTemplate.STR."artifacts/\{artifactId}";
            return keyValueStore.get(key, Artifact.class);
        } catch (Exception e) {
            log.error("Error getting artifact {}", artifactId, e);
            return Optional.empty();
        }
    }

    @Override
    public void putArtifact(Artifact artifact) {
        try {
            String key = StringTemplate.STR."artifacts/\{artifact.id()}";
            keyValueStore.put(key, artifact);
        } catch (Exception e) {
            log.error("Error storing artifact {}", artifact.id(), e);
            throw new RuntimeException("Failed to store artifact", e);
        }
    }

    @Override
    public Optional<Task> claimTask(String taskId) {
        try {
            String key = StringTemplate.STR."tasks/\{taskId}";

            // Read current task
            Optional<Task> currentTaskOpt = keyValueStore.get(key, Task.class);
            if (currentTaskOpt.isEmpty()) {
                return Optional.empty();
            }

            Task currentTask = currentTaskOpt.get();

            // Check if task is ready to be claimed
            if (currentTask.getStatus() != TaskStatus.READY || currentTask.getAssignedTo() != null) {
                return Optional.empty();
            }

            // Attempt CAS: set status to RUNNING and assign to this node
            Task.Builder builder = Task.builder()
                .id(currentTask.getId())
                .workflowId(currentTask.getWorkflowId())
                .type(currentTask.getType())
                .status(TaskStatus.RUNNING)
                .assignedTo(nodeId)
                .createdAt(currentTask.getCreatedAt())
                .startedAt(Instant.now())
                .retryCount(currentTask.getRetryCount())
                .maxRetries(currentTask.getMaxRetries());

            // Add input artifacts
            for (String artifactId : currentTask.getInputArtifacts()) {
                builder.addInputArtifact(artifactId);
            }

            Task claimedTask = builder.build();

            boolean success = keyValueStore.compareAndSet(key, currentTask, claimedTask);
            if (success) {
                return Optional.of(claimedTask);
            } else {
                // Another node claimed it
                return Optional.empty();
            }

        } catch (Exception e) {
            log.error("Error claiming task {}", taskId, e);
            return Optional.empty();
        }
    }

    @Override
    public void updateTaskStatus(String taskId, TaskStatus status, TaskResult result) {
        try {
            String key = StringTemplate.STR."tasks/\{taskId}";
            Optional<Task> taskOpt = keyValueStore.get(key, Task.class);
            if (taskOpt.isEmpty()) {
                log.warn("Task {} not found when updating status", taskId);
                return;
            }

            Task task = taskOpt.get();
            Task.Builder builder = Task.builder()
                .id(task.getId())
                .workflowId(task.getWorkflowId())
                .type(task.getType())
                .status(status)
                .assignedTo(task.getAssignedTo())
                .createdAt(task.getCreatedAt())
                .startedAt(task.getStartedAt())
                .retryCount(task.getRetryCount())
                .maxRetries(task.getMaxRetries());

            // Add input artifacts
            for (String artifactId : task.getInputArtifacts()) {
                builder.addInputArtifact(artifactId);
            }

            // Set completion time if task is done
            if (status == TaskStatus.COMPLETED || status == TaskStatus.FAILED) {
                builder.completedAt(Instant.now());
            }

            // Set error message if failed
            if (result != null && !result.success()) {
                builder.errorMessage(result.errorMessage());
            }

            Task updatedTask = builder.build();

            // Add output artifacts
            if (result != null && result.artifacts() != null) {
                for (String artifactId : result.artifacts()) {
                    updatedTask.getOutputArtifacts().add(artifactId);
                }
            }

            keyValueStore.put(key, updatedTask);

        } catch (Exception e) {
            log.error("Error updating task status for {}", taskId, e);
            throw new RuntimeException("Failed to update task status", e);
        }
    }

    @Override
    public void checkpoint(String taskId, Checkpoint checkpoint) {
        try {
            String key = StringTemplate.STR."checkpoints/\{taskId}";
            keyValueStore.put(key, checkpoint);
        } catch (Exception e) {
            log.error("Error creating checkpoint for task {}", taskId, e);
        }
    }

    @Override
    public Optional<Checkpoint> getCheckpoint(String taskId) {
        try {
            String key = StringTemplate.STR."checkpoints/\{taskId}";
            return keyValueStore.get(key, Checkpoint.class);
        } catch (Exception e) {
            log.error("Error getting checkpoint for task {}", taskId, e);
            return Optional.empty();
        }
    }
}


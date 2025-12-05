package io.orchestrator.node;

import io.orchestrator.config.NodeConfig;
import io.orchestrator.event.EventBus;
import io.orchestrator.storage.KeyValueStore;

import java.util.Optional;

/**
 * Context object providing nodes with access to orchestrator infrastructure.
 * 
 * <p>Immutable and thread-safe. Single instance shared by all nodes of same type.</p>
 */
public interface NodeContext {
    
    /**
     * Returns unique identifier for this node instance.
     * 
     * @return node ID (e.g., "build-42")
     */
    String getNodeId();
    
    /**
     * Returns the event bus for publishing and subscribing to events.
     * 
     * @return event bus implementation
     */
    EventBus getEventBus();
    
    /**
     * Returns the key-value store for metadata and state management.
     * 
     * @return KV store implementation
     */
    KeyValueStore getKeyValueStore();
    
    /**
     * Returns node-specific configuration from orchestrator.yaml.
     * 
     * @return node configuration
     */
    NodeConfig getConfig();
    
    /**
     * Checks if shutdown has been requested.
     * Nodes should check this periodically during long-running operations.
     * 
     * @return true if shutdown requested, false otherwise
     */
    boolean isShutdownRequested();
    
    /**
     * Updates heartbeat timestamp for this node.
     * Should be called periodically (every 10s) to indicate node is alive.
     */
    void heartbeat();
    
    /**
     * Fetches artifact metadata from KV store.
     * 
     * @param artifactId artifact identifier
     * @return artifact metadata or empty if not found
     */
    Optional<Artifact> getArtifact(String artifactId);
    
    /**
     * Stores artifact metadata in KV store.
     * 
     * @param artifact artifact metadata
     */
    void putArtifact(Artifact artifact);
    
    /**
     * Attempts to claim a task atomically via CAS operation.
     * 
     * @param taskId task identifier
     * @return claimed task or empty if already claimed by another node
     */
    Optional<Task> claimTask(String taskId);
    
    /**
     * Updates task status after execution.
     * 
     * @param taskId task identifier
     * @param status new status (COMPLETED, FAILED)
     * @param result execution result
     */
    void updateTaskStatus(String taskId, TaskStatus status, TaskResult result);
    
    /**
     * Creates a checkpoint for long-running task.
     * Allows resumption after crash.
     * 
     * @param taskId task identifier
     * @param checkpoint checkpoint data
     */
    void checkpoint(String taskId, Checkpoint checkpoint);
    
    /**
     * Retrieves checkpoint for task resumption.
     * 
     * @param taskId task identifier
     * @return checkpoint or empty if no checkpoint exists
     */
    Optional<Checkpoint> getCheckpoint(String taskId);
}

package io.orchestrator.node;

import io.orchestrator.storage.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Manages periodic checkpointing for long-running tasks.
 */
public class CheckpointManager {
    
    private static final Logger log = LoggerFactory.getLogger(CheckpointManager.class);
    
    private final KeyValueStore keyValueStore;
    private final ScheduledExecutorService scheduler;
    private final Duration checkpointInterval;
    
    public CheckpointManager(KeyValueStore keyValueStore, ScheduledExecutorService scheduler,
                            Duration checkpointInterval) {
        this.keyValueStore = keyValueStore;
        this.scheduler = scheduler;
        this.checkpointInterval = checkpointInterval;
    }
    
    /**
     * Start periodic checkpointing for a task.
     * 
     * @param taskId the task identifier
     * @param checkpointSupplier function that creates checkpoint data
     * @return a handle to cancel checkpointing
     */
    public ScheduledFuture<?> startPeriodicCheckpointing(String taskId, 
                                                         Supplier<Checkpoint> checkpointSupplier) {
        return scheduler.scheduleAtFixedRate(
            () -> {
                try {
                    Checkpoint checkpoint = checkpointSupplier.get();
                    if (checkpoint != null) {
                        String key = "checkpoints/" + taskId;
                        keyValueStore.put(key, checkpoint);
                        log.debug("Created checkpoint for task {}", taskId);
                    }
                } catch (Exception e) {
                    log.error("Error creating checkpoint for task {}", taskId, e);
                }
            },
            checkpointInterval.toSeconds(),
            checkpointInterval.toSeconds(),
            TimeUnit.SECONDS
        );
    }
    
    /**
     * Get the latest checkpoint for a task.
     */
    public Optional<Checkpoint> getCheckpoint(String taskId) {
        try {
            String key = "checkpoints/" + taskId;
            return keyValueStore.get(key, Checkpoint.class);
        } catch (Exception e) {
            log.error("Error getting checkpoint for task {}", taskId, e);
            return Optional.empty();
        }
    }
    
    /**
     * Delete checkpoint for a completed task.
     */
    public void deleteCheckpoint(String taskId) {
        try {
            String key = "checkpoints/" + taskId;
            keyValueStore.delete(key);
            log.debug("Deleted checkpoint for task {}", taskId);
        } catch (Exception e) {
            log.error("Error deleting checkpoint for task {}", taskId, e);
        }
    }
}


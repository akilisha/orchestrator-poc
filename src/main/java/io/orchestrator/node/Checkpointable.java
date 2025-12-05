package io.orchestrator.node;

/**
 * Interface for nodes that support checkpointing for long-running tasks.
 * Allows tasks to be resumed after crashes.
 */
public interface Checkpointable {
    
    /**
     * Create a checkpoint for the current task state.
     * Called periodically during long-running task execution.
     * 
     * @param taskId the task identifier
     * @return checkpoint data representing current state
     */
    Checkpoint createCheckpoint(String taskId);
    
    /**
     * Resume task execution from a checkpoint.
     * Called when a task needs to be resumed after a crash.
     * 
     * @param taskId the task identifier
     * @param checkpoint the checkpoint to resume from
     * @return true if resumption was successful, false otherwise
     */
    boolean resumeFromCheckpoint(String taskId, Checkpoint checkpoint);
}




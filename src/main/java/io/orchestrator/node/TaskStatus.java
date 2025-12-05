package io.orchestrator.node;

/**
 * Represents the status of a task.
 */
public enum TaskStatus {
    /**
     * Task is ready to be claimed and executed.
     */
    READY,

    /**
     * Task has been claimed by a node and is being executed.
     */
    RUNNING,

    /**
     * Task completed successfully.
     */
    COMPLETED,

    /**
     * Task failed after all retries exhausted.
     */
    FAILED,

    /**
     * Task cancelled.
     */
    CANCELLED
}




package io.orchestrator.node;

/**
 * Represents the current status of a node.
 */
public enum NodeStatus {
    /**
     * Node is being initialized.
     */
    INITIALIZING,
    
    /**
     * Node is idle and waiting for work.
     */
    IDLE,
    
    /**
     * Node is currently executing a task.
     */
    BUSY,
    
    /**
     * Node is shutting down gracefully.
     */
    TERMINATING,
    
    /**
     * Node has been terminated.
     */
    TERMINATED
}

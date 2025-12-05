package io.orchestrator.node;

/**
 * Exception thrown when node initialization fails.
 */
public class NodeInitializationException extends Exception {
    
    public NodeInitializationException(String message) {
        super(message);
    }
    
    public NodeInitializationException(String message, Throwable cause) {
        super(message, cause);
    }
}




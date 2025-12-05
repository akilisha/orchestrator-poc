package io.orchestrator.examples.nodes;

/**
 * Exception thrown when a build fails.
 */
public class BuildException extends Exception {
    
    public BuildException(String message) {
        super(message);
    }
    
    public BuildException(String message, Throwable cause) {
        super(message, cause);
    }
}




package io.orchestrator.visitor;

import io.orchestrator.node.Node;
import io.orchestrator.node.Task;

/**
 * Visitor interface for traversing workflow DAG.
 * Allows cross-cutting concerns without coupling to node implementations.
 */
public interface WorkflowVisitor {
    
    /**
     * Visit a node.
     * 
     * @param node the node being visited
     */
    void visitNode(Node node);
    
    /**
     * Visit a task.
     * 
     * @param task the task being visited
     */
    void visitTask(Task task);
    
    /**
     * Called when starting traversal.
     */
    default void startTraversal() {
        // Default: no-op
    }
    
    /**
     * Called when traversal is complete.
     */
    default void endTraversal() {
        // Default: no-op
    }
}




package io.orchestrator.node;

import java.io.Closeable;
import java.util.List;

/**
 * Core interface for workflow nodes. Nodes are long-lived workers that execute
 * tasks in response to events.
 * 
 * <p>Implementations must be thread-safe and support graceful shutdown via the
 * {@link Closeable} interface.</p>
 * 
 * <p>Nodes are discovered via {@link java.util.ServiceLoader}, so implementations
 * must be registered in META-INF/services/io.orchestrator.node.Node</p>
 */
public interface Node extends Closeable, Runnable {
    
    /**
     * Returns the unique type identifier for this node.
     * 
     * @return node type (e.g., "build", "test", "deploy")
     */
    String getType();
    
    /**
     * Returns the list of event subjects this node subscribes to.
     * 
     * @return list of NATS subjects (e.g., ["git.pushed", "build.completed"])
     */
    List<String> getSubscriptions();
    
    /**
     * Initialize the node with configuration and context.
     * Called once when node is spawned by controller.
     * 
     * @param context provides access to KV store, event bus, and configuration
     * @throws NodeInitializationException if initialization fails
     */
    void initialize(NodeContext context) throws NodeInitializationException;
    
    /**
     * Main execution loop. Called by controller in a virtual thread.
     * Should run indefinitely until shutdown is requested.
     * 
     * <p>Implementation should:</p>
     * <ol>
     *   <li>Subscribe to configured event subjects</li>
     *   <li>Wait for events in a loop</li>
     *   <li>Claim tasks via work-stealing protocol</li>
     *   <li>Execute tasks and publish results</li>
     *   <li>Exit gracefully when interrupted</li>
     * </ol>
     */
    @Override
    void run();
    
    /**
     * Request graceful shutdown. Node should finish current task and exit.
     * Called by controller during graceful shutdown or scale-down.
     */
    void shutdown();
    
    /**
     * Release resources. Called after {@link #run()} completes.
     * Must be idempotent (safe to call multiple times).
     */
    @Override
    void close();
    
    /**
     * Returns current node status.
     * 
     * @return node status (IDLE, BUSY, TERMINATING)
     */
    NodeStatus getStatus();
    
    /**
     * Optional: Returns execution statistics for observability.
     * 
     * @return node statistics or empty if not implemented
     */
    default NodeStatistics getStatistics() {
        return NodeStatistics.empty();
    }
}

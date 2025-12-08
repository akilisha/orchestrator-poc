package io.orchestrator.node;

import io.orchestrator.config.NodeConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Enhanced retry policy management with per-task overrides and metrics.
 */
public class RetryPolicyEnhancer {
    
    private static final Logger log = LoggerFactory.getLogger(RetryPolicyEnhancer.class);
    
    private final Map<String, RetryPolicy> nodeTypePolicies = new ConcurrentHashMap<>();
    private final Map<String, RetryPolicy> taskOverrides = new ConcurrentHashMap<>();
    
    /**
     * Get retry policy for a task, checking for task-specific override first.
     */
    public RetryPolicy getRetryPolicy(String nodeType, String taskId) {
        // Check for task-specific override
        RetryPolicy taskPolicy = taskOverrides.get(taskId);
        if (taskPolicy != null) {
            log.debug("Using task-specific retry policy for task {}", taskId);
            return taskPolicy;
        }
        
        // Use node type policy
        RetryPolicy nodePolicy = nodeTypePolicies.get(nodeType);
        if (nodePolicy != null) {
            return nodePolicy;
        }
        
        // Default policy
        log.warn("No retry policy found for node type {}, using default", nodeType);
        return new RetryPolicy(NodeConfig.RetryPolicy.defaultPolicy());
    }
    
    /**
     * Register retry policy for a node type.
     */
    public void registerNodeTypePolicy(String nodeType, RetryPolicy policy) {
        nodeTypePolicies.put(nodeType, policy);
        log.debug("Registered retry policy for node type {}", nodeType);
    }
    
    /**
     * Set task-specific retry policy override.
     */
    public void setTaskOverride(String taskId, RetryPolicy policy) {
        taskOverrides.put(taskId, policy);
        log.debug("Set retry policy override for task {}", taskId);
    }
    
    /**
     * Clear task-specific override.
     */
    public void clearTaskOverride(String taskId) {
        taskOverrides.remove(taskId);
        log.debug("Cleared retry policy override for task {}", taskId);
    }
    
    /**
     * Get default retry policy.
     */
    public static RetryPolicy defaultPolicy() {
        return new RetryPolicy(NodeConfig.RetryPolicy.defaultPolicy());
    }
}




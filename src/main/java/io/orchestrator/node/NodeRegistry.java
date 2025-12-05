package io.orchestrator.node;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Registry for tracking active nodes.
 */
public class NodeRegistry {
    
    private final Map<String, NodeInfo> nodes = new ConcurrentHashMap<>();
    
    /**
     * Register a node.
     */
    public void register(String nodeId, String nodeType) {
        nodes.put(nodeId, new NodeInfo(nodeId, nodeType, Instant.now()));
    }
    
    /**
     * Update node heartbeat.
     */
    public void updateHeartbeat(String nodeId) {
        NodeInfo info = nodes.get(nodeId);
        if (info != null) {
            info.updateHeartbeat();
        }
    }
    
    /**
     * Unregister a node.
     */
    public void unregister(String nodeId) {
        nodes.remove(nodeId);
    }
    
    /**
     * Get all nodes of a specific type.
     */
    public List<NodeInfo> getNodesByType(String nodeType) {
        List<NodeInfo> result = new ArrayList<>();
        for (NodeInfo info : nodes.values()) {
            if (info.getNodeType().equals(nodeType)) {
                result.add(info);
            }
        }
        return result;
    }
    
    /**
     * Get all active nodes.
     */
    public List<NodeInfo> getAllNodes() {
        return new ArrayList<>(nodes.values());
    }
    
    /**
     * Get node count by type.
     */
    public int getNodeCount(String nodeType) {
        return getNodesByType(nodeType).size();
    }
    
    /**
     * Check if node exists.
     */
    public boolean hasNode(String nodeId) {
        return nodes.containsKey(nodeId);
    }
    
    /**
     * Information about a registered node.
     */
    public static class NodeInfo {
        private final String nodeId;
        private final String nodeType;
        private final Instant registeredAt;
        private Instant lastHeartbeat;
        
        public NodeInfo(String nodeId, String nodeType, Instant registeredAt) {
            this.nodeId = nodeId;
            this.nodeType = nodeType;
            this.registeredAt = registeredAt;
            this.lastHeartbeat = registeredAt;
        }
        
        public void updateHeartbeat() {
            this.lastHeartbeat = Instant.now();
        }
        
        public String getNodeId() {
            return nodeId;
        }
        
        public String getNodeType() {
            return nodeType;
        }
        
        public Instant getRegisteredAt() {
            return registeredAt;
        }
        
        public Instant getLastHeartbeat() {
            return lastHeartbeat;
        }
        
        public boolean isStale(Instant now, java.time.Duration timeout) {
            return now.isAfter(lastHeartbeat.plus(timeout));
        }
    }
}




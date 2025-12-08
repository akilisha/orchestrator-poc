package io.orchestrator.controller;

import io.orchestrator.config.NodeConfig;
import io.orchestrator.config.OrchestratorConfig;
import io.orchestrator.event.EventBus;
import io.orchestrator.metrics.MetricsCollector;
import io.orchestrator.node.Node;
import io.orchestrator.node.NodeContextImpl;
import io.orchestrator.node.NodeRegistry;
import io.orchestrator.node.NodeStatus;
import io.orchestrator.storage.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.function.Supplier;

/**
 * Main controller for workflow orchestration.
 * Manages node pools, reconciliation, and workflow execution.
 */
public class WorkflowController implements Closeable {

    private static final Logger log = LoggerFactory.getLogger(WorkflowController.class);

    private final OrchestratorConfig config;
    private final EventBus eventBus;
    private final KeyValueStore keyValueStore;
    final NodeRegistry nodeRegistry; // Made package-private for API access

    private volatile boolean running = false;
    private ScheduledExecutorService scheduler;
    private ExecutorService nodeExecutor;
    private volatile boolean shutdownRequested = false;
    private final Map<String, Supplier<Node>> nodeFactories = new ConcurrentHashMap<>();
    private final Map<String, NodeInstance> activeNodes = new ConcurrentHashMap<>();
    private final OrphanDetector orphanDetector;
    private final MetricsCollector metricsCollector;

    public WorkflowController(OrchestratorConfig config, EventBus eventBus,
                             KeyValueStore keyValueStore) {
        this(config, eventBus, keyValueStore, null);
    }

    public WorkflowController(OrchestratorConfig config, EventBus eventBus,
                             KeyValueStore keyValueStore,
                             io.orchestrator.metrics.MetricsCollector metricsCollector) {
        this.config = config;
        this.eventBus = eventBus;
        this.keyValueStore = keyValueStore;
        this.nodeRegistry = new NodeRegistry();
        this.orphanDetector = new OrphanDetector(nodeRegistry, keyValueStore, eventBus, config.heartbeatTimeout());
        this.metricsCollector = metricsCollector;
    }

    /**
     * Register a node type factory.
     */
    public void registerNodeType(String nodeType, Supplier<Node> factory) {
        nodeFactories.put(nodeType, factory);
        log.info("Registered node type: {}", nodeType);
    }

    /**
     * Start the controller.
     */
    public void start() {
        if (running) {
            log.warn("Controller already running");
            return;
        }

        running = true;
        scheduler = Executors.newScheduledThreadPool(2);
        nodeExecutor = Executors.newVirtualThreadPerTaskExecutor();

        log.info("Starting workflow controller");

        // Start reconciliation loop
        scheduler.scheduleWithFixedDelay(
            this::reconcile,
            0,
            config.reconciliationInterval().toSeconds(),
            TimeUnit.SECONDS
        );

        log.info("Controller started");
    }

    /**
     * Reconciliation loop - runs periodically to maintain desired state.
     */
    private void reconcile() {
        if (!running) {
            return;
        }

        long startTime = System.currentTimeMillis();
        try {
            log.debug("Running reconciliation loop");

            // 1. Check node health
            checkNodeHealth();

            // 2. Detect orphaned tasks
            detectOrphanedTasks();

            // 3. Scale node pools
            scaleNodePools();

        } catch (Exception e) {
            log.error("Error in reconciliation loop", e);
        } finally {
            if (metricsCollector != null) {
                long duration = System.currentTimeMillis() - startTime;
                metricsCollector.recordReconciliationDuration(duration);
            }
        }
    }

    /**
     * Check health of all nodes and remove stale ones.
     */
    private void checkNodeHealth() {
        Instant now = Instant.now();
        Duration timeout = config.heartbeatTimeout();

        List<NodeRegistry.NodeInfo> allNodes = nodeRegistry.getAllNodes();
        for (NodeRegistry.NodeInfo nodeInfo : allNodes) {
            if (nodeInfo.isStale(now, timeout)) {
                log.warn("Node {} is stale, removing", nodeInfo.getNodeId());
                terminateNode(nodeInfo.getNodeId());
            } else if (metricsCollector != null) {
                // Record heartbeat age
                long ageSeconds = Duration.between(nodeInfo.getLastHeartbeat(), now).getSeconds();
                metricsCollector.recordNodeHeartbeatAge(nodeInfo.getNodeId(), ageSeconds);
            }
        }
    }

    /**
     * Detect tasks assigned to dead nodes and reassign them.
     */
    private void detectOrphanedTasks() {
        orphanDetector.detectAndRecoverOrphans();
    }

    /**
     * Scale node pools based on configuration and workload.
     */
    private void scaleNodePools() {
        for (Map.Entry<String, NodeConfig> entry : config.nodeConfigs().entrySet()) {
            String nodeType = entry.getKey();
            NodeConfig nodeConfig = entry.getValue();

            int currentCount = nodeRegistry.getNodeCount(nodeType);
            int minInstances = nodeConfig.minInstances();
            int maxInstances = nodeConfig.maxInstances();

            // Ensure minimum instances
            while (currentCount < minInstances) {
                spawnNode(nodeType);
                currentCount++;
            }

            // Check if we need to scale up (based on workload)
            // For now, just ensure we're within min/max bounds
            if (currentCount > maxInstances) {
                // Scale down - terminate idle nodes
                terminateIdleNode(nodeType);
            }
        }
    }

    /**
     * Spawn a new node instance.
     */
    private void spawnNode(String nodeType) {
        Supplier<Node> factory = nodeFactories.get(nodeType);
        if (factory == null) {
            log.warn("No factory registered for node type: {}", nodeType);
            return;
        }

        NodeConfig nodeConfig = config.getNodeConfig(nodeType);
        if (nodeConfig == null) {
            log.warn("No config found for node type: {}", nodeType);
            return;
        }

        try {
            Node node = factory.get();
            String nodeId = generateNodeId(nodeType);

            // Create node context
            NodeContextImpl context = new NodeContextImpl(
                nodeId,
                eventBus,
                keyValueStore,
                nodeConfig
            );

            // Initialize node
            node.initialize(context);

            // Register node
            nodeRegistry.register(nodeId, nodeType);

            // Store node metadata in KV
            storeNodeMetadata(nodeId, nodeType);

            // Start node in virtual thread
            Thread nodeThread = Thread.ofVirtual().start(() -> {
                try {
                    node.run();
                } catch (Exception e) {
                    log.error("Error in node execution", e);
                } finally {
                    cleanupNode(nodeId, node);
                }
            });

            // Track node instance
            activeNodes.put(nodeId, new NodeInstance(node, context, nodeThread));

            // Record metrics
            if (metricsCollector != null) {
                metricsCollector.recordNodeStatus(nodeType, NodeStatus.IDLE);
            }

            log.info("Spawned node {} of type {}", nodeId, nodeType);

        } catch (Exception e) {
            log.error("Error spawning node of type {}", nodeType, e);
        }
    }

    /**
     * Terminate a node gracefully.
     */
    private void terminateNode(String nodeId) {
        NodeInstance instance = activeNodes.get(nodeId);
        if (instance == null) {
            return;
        }

        log.info("Terminating node {}", nodeId);

        // Request shutdown
        instance.getContext().requestShutdown();
        instance.getNode().shutdown();

        // Wait for node to finish (with timeout)
        try {
            instance.getThread().join(Duration.ofSeconds(30).toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for node {} to terminate", nodeId);
        }

        // Cleanup
        cleanupNode(nodeId, instance.getNode());
    }

    /**
     * Force terminate a node immediately.
     */
    private void forceTerminateNode(String nodeId) {
        NodeInstance instance = activeNodes.get(nodeId);
        if (instance == null) {
            return;
        }

        log.warn("Force terminating node {}", nodeId);
        instance.getThread().interrupt();
        cleanupNode(nodeId, instance.getNode());
    }

    /**
     * Terminate an idle node of the specified type.
     */
    private void terminateIdleNode(String nodeType) {
        List<NodeRegistry.NodeInfo> nodes = nodeRegistry.getNodesByType(nodeType);
        if (nodes.isEmpty()) {
            return;
        }

        // Find the most idle node (oldest last heartbeat)
        NodeRegistry.NodeInfo mostIdle = nodes.get(0);
        for (NodeRegistry.NodeInfo node : nodes) {
            if (node.getLastHeartbeat().isBefore(mostIdle.getLastHeartbeat())) {
                mostIdle = node;
            }
        }

        terminateNode(mostIdle.getNodeId());
    }

    /**
     * Cleanup after node termination.
     */
    private void cleanupNode(String nodeId, Node node) {
        try {
            node.close();
            activeNodes.remove(nodeId);
            nodeRegistry.unregister(nodeId);

            // Remove from KV store
            keyValueStore.delete(StringTemplate.STR."nodes/\{nodeId}");

            log.info("Cleaned up node {}", nodeId);
        } catch (Exception e) {
            log.error("Error cleaning up node {}", nodeId, e);
        }
    }

    /**
     * Store node metadata in KV store.
     */
    private void storeNodeMetadata(String nodeId, String nodeType) {
        try {
            String key = "nodes/" + nodeId;
            Map<String, Object> metadata = Map.of(
                "id", nodeId,
                "type", nodeType,
                "status", "idle",
                "registered_at", Instant.now().toString()
            );
            keyValueStore.put(key, metadata);
        } catch (Exception e) {
            log.error("Error storing node metadata for {}", nodeId, e);
        }
    }

    /**
     * Generate a unique node ID.
     */
    private String generateNodeId(String nodeType) {
        return StringTemplate.STR."\{nodeType}-\{System.currentTimeMillis()}-\{System.nanoTime()}";
    }

    @Override
    public void close() {
        close(Duration.ofSeconds(30));
    }

    /**
     * Close with a specific timeout.
     */
    public void close(Duration timeout) {
        if (!running) {
            return;
        }

        log.info("Shutting down controller with timeout: {}", timeout);
        shutdownRequested = true;
        running = false;

        // Terminate all nodes with timeout
        long timeoutMs = timeout.toMillis();
        long startTime = System.currentTimeMillis();

        for (String nodeId : new ArrayList<>(activeNodes.keySet())) {
            if (System.currentTimeMillis() - startTime > timeoutMs) {
                log.warn("Shutdown timeout exceeded, forcing termination");
                break;
            }
            terminateNode(nodeId);
        }

        // Force terminate remaining nodes
        for (String nodeId : new ArrayList<>(activeNodes.keySet())) {
            forceTerminateNode(nodeId);
        }

        // Shutdown executors
        if (scheduler != null) {
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(30, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        if (nodeExecutor != null) {
            nodeExecutor.shutdown();
            try {
                if (!nodeExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                    nodeExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                nodeExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        log.info("Controller shut down complete");
    }

    /**
     * Internal class to track node instances.
     */
    private static class NodeInstance {
        private final Node node;
        private final NodeContextImpl context;
        private final Thread thread;

        public NodeInstance(Node node, NodeContextImpl context, Thread thread) {
            this.node = node;
            this.context = context;
            this.thread = thread;
        }

        public Node getNode() {
            return node;
        }

        public NodeContextImpl getContext() {
            return context;
        }

        public Thread getThread() {
            return thread;
        }
    }
}

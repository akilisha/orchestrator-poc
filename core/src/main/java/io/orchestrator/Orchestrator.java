package io.orchestrator;

import io.orchestrator.config.NodeConfig;
import io.orchestrator.config.OrchestratorConfig;
import io.orchestrator.event.EventBus;
import io.orchestrator.event.InMemoryEventBus;
import io.orchestrator.node.*;
import io.orchestrator.storage.InMemoryKeyValueStore;
import io.orchestrator.storage.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Main orchestrator that discovers and manages node plugins.
 *
 * Uses Java ServiceLoader to discover Node implementations from plugins.
 * Nodes can be dropped as JARs in the classpath and will be auto-discovered.
 */
public class Orchestrator implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Orchestrator.class);

    private final OrchestratorConfig config;
    private final EventBus eventBus;
    private final KeyValueStore kvStore;
    private final NodeRegistry nodeRegistry;

    private final Map<String, List<NodeInstance>> runningNodes = new ConcurrentHashMap<>();
    private volatile boolean running = false;

    public Orchestrator(OrchestratorConfig config) {
        this.config = config;
        this.eventBus = createEventBus(config);
        this.kvStore = createKeyValueStore(config);
        this.nodeRegistry = new NodeRegistry();
    }

    /**
     * Discover and load all node plugins using ServiceLoader.
     */
    public void start() throws Exception {
        if (running) {
            throw new IllegalStateException("Orchestrator is already running");
        }

        log.info("=".repeat(80));
        log.info("Starting Orchestrator - Discovering Node Plugins");
        log.info("=".repeat(80));

        // Discover all Node implementations via ServiceLoader
        ServiceLoader<Node> serviceLoader = ServiceLoader.load(Node.class);
        List<Node> discoveredNodes = new ArrayList<>();

        for (Node node : serviceLoader) {
            discoveredNodes.add(node);
            log.info("Discovered plugin: {} (type: {})",
                node.getClass().getName(), node.getType());
        }

        if (discoveredNodes.isEmpty()) {
            log.warn("No node plugins discovered! Make sure plugin JARs are on classpath with META-INF/services/io.orchestrator.node.Node");
            return;
        }

        // Group nodes by type
        Map<String, List<Node>> nodesByType = discoveredNodes.stream()
            .collect(Collectors.groupingBy(Node::getType));

        log.info("Found {} unique node types", nodesByType.size());

        // Start instances of each node type based on configuration
        for (Map.Entry<String, List<Node>> entry : nodesByType.entrySet()) {
            String nodeType = entry.getKey();
            List<Node> nodesOfType = entry.getValue();

            if (nodesOfType.size() > 1) {
                log.warn("Multiple implementations found for node type '{}', using first: {}",
                    nodeType, nodesOfType.getFirst().getClass().getName());
            }

            // Get configuration for this node type (or use default with instance count 1)
            NodeConfig nodeConfig = config.getNodeConfig(nodeType);

            int instanceCount = nodeConfig != null ? nodeConfig.minInstances() : 1;
            log.info("Starting {} instance(s) of node type '{}'", instanceCount, nodeType);

            List<NodeInstance> instances = new ArrayList<>();
            for (int i = 0; i < instanceCount; i++) {
                NodeInstance instance = startNodeInstance(
                    nodesOfType.getFirst().getClass(),
                    nodeType,
                    i + 1,
                    nodeConfig
                );
                instances.add(instance);
            }

            runningNodes.put(nodeType, instances);
        }

        running = true;

        log.info("=".repeat(80));
        log.info("Orchestrator started with {} node types, {} total instances",
            runningNodes.size(),
            runningNodes.values().stream().mapToInt(List::size).sum());
        log.info("=".repeat(80));
    }

    /**
     * Start a single instance of a node.
     */
    private NodeInstance startNodeInstance(
        Class<? extends Node> nodeClass,
        String nodeType,
        int instanceNumber,
        NodeConfig config
    ) throws Exception {

        // Create new instance
        Node node = nodeClass.getDeclaredConstructor().newInstance();

        String nodeId = String.format("%s-%d", nodeType, instanceNumber);

        // Create context
        NodeContext context = new NodeContextImpl(
            nodeId,
            eventBus,
            kvStore,
            config
        );

        // Initialize node
        node.initialize(context);
        nodeRegistry.register(nodeId, nodeType);

        // Start node in virtual thread
        Thread nodeThread = Thread.ofVirtual().start(node);

        log.info("  ✓ Started node instance: {}", nodeId);

        return new NodeInstance(nodeId, node, nodeThread);
    }

    /**
     * Get the event bus for publishing workflow events.
     */
    public EventBus getEventBus() {
        return eventBus;
    }

    /**
     * Get the key-value store for workflow metadata.
     */
    public KeyValueStore getKeyValueStore() {
        return kvStore;
    }

    /**
     * Get statistics for all running nodes.
     */
    public Map<String, List<NodeStatistics>> getNodeStatistics() {
        Map<String, List<NodeStatistics>> stats = new HashMap<>();

        for (Map.Entry<String, List<NodeInstance>> entry : runningNodes.entrySet()) {
            List<NodeStatistics> nodeStats = entry.getValue().stream()
                .map(instance -> instance.node.getStatistics())
                .collect(Collectors.toList());
            stats.put(entry.getKey(), nodeStats);
        }

        return stats;
    }

    /**
     * Shutdown all running nodes.
     */
    @Override
    public void close() throws Exception {
        if (!running) {
            return;
        }

        log.info("Shutting down orchestrator...");

        for (List<NodeInstance> instances : runningNodes.values()) {
            for (NodeInstance instance : instances) {
                try {
                    instance.node.shutdown();
                    instance.thread.join(5000); // Wait up to 5 seconds
                    instance.node.close();
                } catch (Exception e) {
                    log.error("Error shutting down node {}", instance.nodeId, e);
                }
            }
        }

        runningNodes.clear();
        running = false;

        log.info("Orchestrator shutdown complete");
    }

    private EventBus createEventBus(OrchestratorConfig config) {
        // For now, always use InMemoryEventBus
        // Could be extended to use NATS or other event bus based on config
        return new InMemoryEventBus();
    }

    private KeyValueStore createKeyValueStore(OrchestratorConfig config) {
        // For now, always use InMemoryKeyValueStore
        // Could be extended to use Redis, etcd, etc. based on config
        return new InMemoryKeyValueStore();
    }

    /**
     * Helper class to track running node instances.
     */
    private static class NodeInstance {
        final String nodeId;
        final Node node;
        final Thread thread;

        NodeInstance(String nodeId, Node node, Thread thread) {
            this.nodeId = nodeId;
            this.node = node;
            this.thread = thread;
        }
    }
}

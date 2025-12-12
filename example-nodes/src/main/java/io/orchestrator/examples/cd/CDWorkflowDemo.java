package io.orchestrator.examples.cd;

import io.orchestrator.config.NodeConfig;
import io.orchestrator.event.Event;
import io.orchestrator.event.EventBus;
import io.orchestrator.event.InMemoryEventBus;
import io.orchestrator.examples.cd.nodes.*;
import io.orchestrator.node.*;
import io.orchestrator.storage.InMemoryKeyValueStore;
import io.orchestrator.storage.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Event-driven CD workflow demonstration.
 *
 * Workflow: git.release → read release info → build image → retrieve config → deploy image → smoketest → traffic switch
 *
 * Background observers:
 * - TracingNode: Logs all workflow activities
 * - MetricsNode: Measures and logs time spent on each stage
 *
 * This demo showcases:
 * - Pure event-driven CD pipeline
 * - Nodes self-create tasks when triggered
 * - Background observer nodes (tracing, metrics)
 * - Manual traffic switch with approval delay
 * - Clean KV usage (artifact paths only, with cleanup)
 */
public class CDWorkflowDemo {

    private static final Logger log = LoggerFactory.getLogger(CDWorkflowDemo.class);

    public static void main(String[] args) throws Exception {
        log.info("=".repeat(80));
        log.info("Starting Event-Driven CD Workflow Demo");
        log.info("Pipeline: git.release → release-reader → image-builder → config-retrieval");
        log.info("          → image-deployer → smoketest → traffic-switch");
        log.info("Background: TracingNode (logging) + MetricsNode (measuring)");
        log.info("=".repeat(80));

        // Create infrastructure
        KeyValueStore kvStore = new InMemoryKeyValueStore();
        EventBus eventBus = new InMemoryEventBus();
        NodeRegistry nodeRegistry = new NodeRegistry();

        // Create workflow ID
        String workflowId = "cd-workflow-" + System.currentTimeMillis();

        // Track workflow completion
        CountDownLatch workflowComplete = new CountDownLatch(1);

        // Subscribe to final event to shut down demo
        eventBus.subscribe("traffic.switched", event -> {
            log.info("=".repeat(80));
            log.info("CD WORKFLOW COMPLETED SUCCESSFULLY!");
            log.info("=".repeat(80));
            workflowComplete.countDown();
        });

        // Create default node configuration
        NodeConfig.RetryPolicy retryPolicy = new NodeConfig.RetryPolicy(
            3,
            NodeConfig.RetryPolicy.BackoffType.EXPONENTIAL,
            Duration.ofSeconds(1),
            Duration.ofSeconds(10),
            2.0,
            true
        );

        NodeConfig defaultConfig = new NodeConfig(
            "default",
            1,
            1,
            Duration.ofMinutes(5),
            retryPolicy,
            Map.of()
        );

        // Create and start all nodes
        List<NodeRunner> nodeRunners = new ArrayList<>();

        log.info("Initializing CD pipeline nodes...");

        // Background observer nodes (start first so they catch all events)
        TracingNode tracingNode = new TracingNode();
        nodeRunners.add(startNode(tracingNode, "tracing-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - TracingNode ready (observes: ALL events)");

        MetricsNode metricsNode = new MetricsNode();
        nodeRunners.add(startNode(metricsNode, "metrics-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - MetricsNode ready (measures: ALL events)");

        // 1. Release Reader Node (git.release → release.info.read)
        ReleaseReaderNode releaseReaderNode = new ReleaseReaderNode();
        nodeRunners.add(startNode(releaseReaderNode, "release-reader-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - ReleaseReaderNode ready (listens: git.release → publishes: release.info.read)");

        // 2. Image Builder Node (release.info.read → image.built)
        ImageBuilderNode imageBuilderNode = new ImageBuilderNode();
        nodeRunners.add(startNode(imageBuilderNode, "image-builder-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - ImageBuilderNode ready (listens: release.info.read → publishes: image.built)");

        // 3. Deployment Config Node (image.built → config.retrieved)
        DeploymentConfigNode deploymentConfigNode = new DeploymentConfigNode();
        nodeRunners.add(startNode(deploymentConfigNode, "deployment-config-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - DeploymentConfigNode ready (listens: image.built → publishes: config.retrieved)");

        // 4. Image Deployer Node (config.retrieved → image.deployed)
        ImageDeployerNode imageDeployerNode = new ImageDeployerNode();
        nodeRunners.add(startNode(imageDeployerNode, "image-deployer-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - ImageDeployerNode ready (listens: config.retrieved → publishes: image.deployed)");

        // 5. Smoke Test Node (image.deployed → smoketest.passed)
        SmokeTestNode smokeTestNode = new SmokeTestNode();
        nodeRunners.add(startNode(smokeTestNode, "smoketest-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - SmokeTestNode ready (listens: image.deployed → publishes: smoketest.passed)");

        // 6. Traffic Switch Node (smoketest.passed → traffic.switched)
        TrafficSwitchNode trafficSwitchNode = new TrafficSwitchNode();
        nodeRunners.add(startNode(trafficSwitchNode, "traffic-switch-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - TrafficSwitchNode ready (listens: smoketest.passed → publishes: traffic.switched)");

        log.info("All {} nodes initialized and running", nodeRunners.size());
        log.info("=".repeat(80));

        // Give nodes time to subscribe
        Thread.sleep(500);

        log.info("Triggering CD workflow with git.release event...");
        log.info("=".repeat(80));

        // Kick off the workflow with git.release event (pure event-driven, no task storage)
        Event gitReleaseEvent = Event.builder()
            .subject("git.release")
            .putPayload("workflow_id", workflowId)
            .putPayload("release_tag", "v1.2.3")
            .putPayload("environment", "production")
            .putPayload("commit_sha", "abc123def456")
            .build();

        eventBus.publish(gitReleaseEvent);

        // Wait for workflow completion (with timeout)
        boolean completed = workflowComplete.await(120, TimeUnit.SECONDS);

        if (completed) {
            log.info("");
            log.info("CD workflow completed successfully!");
            log.info("");

            // Print node statistics
            log.info("Node Statistics:");
            for (NodeRunner runner : nodeRunners) {
                NodeStatistics stats = runner.node.getStatistics();
                log.info("  {} - Tasks: {}, Success: {}, Failed: {}, Avg Duration: {}ms",
                    runner.nodeId,
                    stats.getTotalTasks(),
                    stats.getSuccessfulTasks(),
                    stats.getFailedTasks(),
                    stats.getAverageDurationMs());
            }
        } else {
            log.error("CD workflow did not complete within timeout!");
        }

        log.info("=".repeat(80));
        log.info("Shutting down...");

        // Shutdown all nodes
        for (NodeRunner runner : nodeRunners) {
            runner.shutdown();
        }

        log.info("CD Demo completed");
    }

    /**
     * Start a node in a separate thread.
     */
    private static NodeRunner startNode(
        Node node,
        String nodeId,
        EventBus eventBus,
        KeyValueStore kvStore,
        NodeConfig config,
        NodeRegistry nodeRegistry
    ) throws NodeInitializationException {

        NodeContext context = new NodeContextImpl(
            nodeId,
            eventBus,
            kvStore,
            config
        );

        node.initialize(context);
        nodeRegistry.register(nodeId, node.getType());

        Thread nodeThread = Thread.ofVirtual().start(node::run);

        return new NodeRunner(node, nodeId, nodeThread);
    }

    /**
     * Helper class to manage node lifecycle.
     */
    private static class NodeRunner {
        final Node node;
        final String nodeId;
        final Thread thread;

        NodeRunner(Node node, String nodeId, Thread thread) {
            this.node = node;
            this.nodeId = nodeId;
            this.thread = thread;
        }

        void shutdown() throws InterruptedException {
            node.shutdown();
            thread.join(5000); // Wait up to 5 seconds
            node.close();
        }
    }
}

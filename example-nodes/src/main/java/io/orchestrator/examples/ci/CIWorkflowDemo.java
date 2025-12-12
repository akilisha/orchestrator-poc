package io.orchestrator.examples.ci;

import io.orchestrator.config.NodeConfig;
import io.orchestrator.event.Event;
import io.orchestrator.event.EventBus;
import io.orchestrator.event.InMemoryEventBus;
import io.orchestrator.examples.ci.nodes.ApprovalNode;
import io.orchestrator.examples.ci.nodes.BuildJarNode;
import io.orchestrator.examples.ci.nodes.CompileNode;
import io.orchestrator.examples.ci.nodes.PublishJarNode;
import io.orchestrator.examples.ci.nodes.ScanJarNode;
import io.orchestrator.examples.ci.nodes.SmokeTestNode;
import io.orchestrator.examples.ci.nodes.UnitTestNode;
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
 * Event-driven workflow demonstration.
 *
 * Workflow: git.pushed → compile → unittest → build-jar → (scan + smoketest parallel) → approval → publish
 *
 * This demo showcases:
 * - Pure event-driven coordination (no imperative orchestration)
 * - Nodes self-create tasks when triggered
 * - Natural parallelism (scan + smoketest)
 * - Join pattern (approval waits for both)
 */
public class CIWorkflowDemo {

    private static final Logger log = LoggerFactory.getLogger(CIWorkflowDemo.class);

    public static void main(String[] args) throws Exception {
        log.info("=".repeat(80));
        log.info("Starting Event-Driven Workflow Orchestrator Demo");
        log.info("Pipeline: git.pushed → compile → unittest → build-jar → (scan + smoketest) → approval → publish");
        log.info("=".repeat(80));

        // Create infrastructure
        KeyValueStore kvStore = new InMemoryKeyValueStore();
        EventBus eventBus = new InMemoryEventBus();
        NodeRegistry nodeRegistry = new NodeRegistry();

        // Create workflow ID
        String workflowId = "workflow-" + System.currentTimeMillis();

        // Track workflow completion (just to know when to shut down demo)
        CountDownLatch workflowComplete = new CountDownLatch(1);

        // Subscribe to final event to shut down demo
        eventBus.subscribe("jar.published", event -> {
            log.info("=".repeat(80));
            log.info("WORKFLOW COMPLETED SUCCESSFULLY!");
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

        log.info("Initializing pipeline nodes...");

        // 1. Compile Node (git.pushed → compile.completed)
        CompileNode compileNode = new CompileNode();
        nodeRunners.add(startNode(compileNode, "compile-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - CompileNode ready (listens: git.pushed → publishes: compile.completed)");

        // 2. Unit Test Node (compile.completed → unittest.completed)
        UnitTestNode testNode = new UnitTestNode();
        nodeRunners.add(startNode(testNode, "test-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - UnitTestNode ready (listens: compile.completed → publishes: unittest.completed)");

        // 3. Build JAR Node (unittest.completed → jar.built)
        BuildJarNode buildJarNode = new BuildJarNode();
        nodeRunners.add(startNode(buildJarNode, "build-jar-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - BuildJarNode ready (listens: unittest.completed → publishes: jar.built)");

        // 4. Scan JAR Node (jar.built → scan.completed) [parallel with smoketest]
        ScanJarNode scanNode = new ScanJarNode();
        nodeRunners.add(startNode(scanNode, "scan-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - ScanJarNode ready (listens: jar.built → publishes: scan.completed) [PARALLEL]");

        // 5. Smoke Test Node (jar.built → smoketest.completed) [parallel with scan]
        SmokeTestNode smokeTestNode = new SmokeTestNode();
        nodeRunners.add(startNode(smokeTestNode, "smoketest-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - SmokeTestNode ready (listens: jar.built → publishes: smoketest.completed) [PARALLEL]");

        // 6. Approval Node (scan.completed + smoketest.completed → approval.granted) [JOIN]
        ApprovalNode approvalNode = new ApprovalNode();
        nodeRunners.add(startNode(approvalNode, "approval-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - ApprovalNode ready (listens: scan.completed + smoketest.completed → publishes: approval.granted) [JOIN]");

        // 7. Publish JAR Node (approval.granted → jar.published)
        PublishJarNode publishNode = new PublishJarNode();
        nodeRunners.add(startNode(publishNode, "publish-1", eventBus, kvStore, defaultConfig, nodeRegistry));
        log.info("  - PublishJarNode ready (listens: approval.granted → publishes: jar.published)");

        log.info("All {} nodes initialized and running", nodeRunners.size());
        log.info("=".repeat(80));

        // Give nodes time to subscribe
        Thread.sleep(500);

        log.info("Triggering workflow with git.pushed event...");
        log.info("=".repeat(80));

        // Kick off the workflow with git.pushed event (pure event-driven, no task storage)
        Event gitPushedEvent = Event.builder()
            .subject("git.pushed")
            .putPayload("workflow_id", workflowId)
            .putPayload("commit_sha", "abc123def456")
            .putPayload("branch", "main")
            .putPayload("author", "demo-user")
            .build();

        eventBus.publish(gitPushedEvent);

        // Wait for workflow completion (with timeout)
        boolean completed = workflowComplete.await(60, TimeUnit.SECONDS);

        if (completed) {
            log.info("");
            log.info("Workflow completed successfully!");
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
            log.error("Workflow did not complete within timeout!");
        }

        log.info("=".repeat(80));
        log.info("Shutting down...");

        // Shutdown all nodes
        for (NodeRunner runner : nodeRunners) {
            runner.shutdown();
        }

        log.info("Demo completed");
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

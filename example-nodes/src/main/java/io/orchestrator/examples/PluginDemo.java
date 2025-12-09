package io.orchestrator.examples;

import io.orchestrator.Orchestrator;
import io.orchestrator.config.OrchestratorConfig;
import io.orchestrator.event.Event;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Demonstration of the plugin-based orchestrator.
 *
 * This demo shows how the Orchestrator automatically discovers and loads
 * node plugins using Java ServiceLoader. No manual node instantiation needed!
 *
 * Nodes are discovered from META-INF/services/io.orchestrator.node.Node
 */
public class PluginDemo {

    private static final Logger log = LoggerFactory.getLogger(PluginDemo.class);

    public static void main(String[] args) throws Exception {
        log.info("=".repeat(80));
        log.info("Plugin-Based Orchestrator Demo");
        log.info("Automatically discovering and loading node plugins...");
        log.info("=".repeat(80));

        // Create orchestrator with default config
        // It will auto-discover ALL node plugins via ServiceLoader!
        Orchestrator orchestrator = new Orchestrator(OrchestratorConfig.defaultConfig());

        // Start the orchestrator - this discovers and starts all plugins
        orchestrator.start();

        // Track workflow completion
        CountDownLatch ciComplete = new CountDownLatch(1);
        CountDownLatch cdComplete = new CountDownLatch(1);

        // Subscribe to completion events
        orchestrator.getEventBus().subscribe("jar.published", event -> {
            log.info("✓ CI workflow completed!");
            ciComplete.countDown();
        });

        orchestrator.getEventBus().subscribe("traffic.switched", event -> {
            log.info("✓ CD workflow completed!");
            cdComplete.countDown();
        });

        // Give nodes time to initialize
        Thread.sleep(1000);

        log.info("");
        log.info("=".repeat(80));
        log.info("Running CI Workflow (git.pushed → compile → ... → publish)");
        log.info("=".repeat(80));

        // Trigger CI workflow
        String ciWorkflowId = "ci-workflow-" + System.currentTimeMillis();
        orchestrator.getEventBus().publish(Event.builder()
            .subject("git.pushed")
            .putPayload("workflow_id", ciWorkflowId)
            .putPayload("commit_sha", "abc123")
            .build());

        // Wait for CI completion
        if (ciComplete.await(60, TimeUnit.SECONDS)) {
            log.info("CI workflow completed successfully!");
        } else {
            log.error("CI workflow timeout!");
        }

        Thread.sleep(2000);

        log.info("");
        log.info("=".repeat(80));
        log.info("Running CD Workflow (git.release → build image → ... → traffic switch)");
        log.info("=".repeat(80));

        // Trigger CD workflow
        String cdWorkflowId = "cd-workflow-" + System.currentTimeMillis();
        orchestrator.getEventBus().publish(Event.builder()
            .subject("git.release")
            .putPayload("workflow_id", cdWorkflowId)
            .putPayload("release_tag", "v1.0.0")
            .build());

        // Wait for CD completion
        if (cdComplete.await(120, TimeUnit.SECONDS)) {
            log.info("CD workflow completed successfully!");
        } else {
            log.error("CD workflow timeout!");
        }

        log.info("");
        log.info("=".repeat(80));
        log.info("Workflow Statistics:");
        log.info("=".repeat(80));

        // Print statistics for all discovered nodes
        orchestrator.getNodeStatistics().forEach((nodeType, statsList) -> {
            log.info("Node Type: {}", nodeType);
            statsList.forEach(stats -> {
                log.info("  - Tasks: {}, Success: {}, Failed: {}, Avg Duration: {}ms",
                    stats.getTotalTasks(),
                    stats.getSuccessfulTasks(),
                    stats.getFailedTasks(),
                    stats.getAverageDurationMs());
            });
        });

        log.info("=".repeat(80));
        log.info("Shutting down orchestrator...");

        // Shutdown - automatically stops all discovered nodes
        orchestrator.close();

        log.info("Demo completed");
    }
}

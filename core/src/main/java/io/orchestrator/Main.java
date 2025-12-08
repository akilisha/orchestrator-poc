package io.orchestrator;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.nats.client.Connection;
import io.nats.client.Nats;
import io.orchestrator.api.OrchestratorApi;
import io.orchestrator.config.NodeConfig;
import io.orchestrator.config.OrchestratorConfig;
import io.orchestrator.controller.WorkflowController;
import io.orchestrator.event.EventBus;
import io.orchestrator.event.InMemoryEventBus;
import io.orchestrator.event.NatsEventBus;
import io.orchestrator.metrics.MetricsCollector;
import io.orchestrator.node.Node;
import io.orchestrator.node.NodeRegistry;
import io.orchestrator.storage.InMemoryKeyValueStore;
import io.orchestrator.storage.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.ServiceLoader;

/**
 * Main application entry point for the Event-Driven Workflow Orchestrator.
 */
public class Main {

    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) {
        try {
            log.info("Starting Event-Driven Workflow Orchestrator");

            // Load configuration
            OrchestratorConfig config = createDefaultConfig();

            // For development: use in-memory KV store
            // In production, use NatsKeyValueStore
            KeyValueStore kvStore = new InMemoryKeyValueStore();

            // Connect to NATS (or use embedded for development)
            try (Connection natsConnection = Nats.connect(config.natsUrl())) {
                EventBus eventBus;

                try {
                    eventBus = new NatsEventBus(natsConnection);
                    log.info("Connected to NATS: {}", config.natsUrl());
                } catch (Exception e) {
                    log.warn("Failed to create NATS event bus, using in-memory event bus", e);
                    eventBus = new InMemoryEventBus();
                    log.info("Using in-memory event bus for development");
                }

                // Create metrics registry (Prometheus for production)
                MeterRegistry meterRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
                MetricsCollector metricsCollector = new MetricsCollector(meterRegistry);

                // Create controller with metrics
                WorkflowController controller = new WorkflowController(
                        config, eventBus, kvStore, metricsCollector);

                // Get node registry from controller for API
                NodeRegistry nodeRegistry = getNodeRegistry(controller);

                // Start REST API (optional - can be disabled)
                int apiPort = getApiPort();
                OrchestratorApi api = new OrchestratorApi(apiPort, controller, nodeRegistry, kvStore, meterRegistry);
                        log.info("REST API started on port {}", apiPort);

                // Discover and register node implementations via ServiceLoader
                log.info("Discovering node implementations");
                ServiceLoader<Node> loader = ServiceLoader.load(Node.class);

                int nodeTypesRegistered = 0;
                for (Node node : loader) {
                    String nodeType = node.getType();
                    log.info("Discovered node type: {}", nodeType);

                    // Register factory that creates new instances
                    controller.registerNodeType(nodeType, () -> {
                        try {
                            return node.getClass().getDeclaredConstructor().newInstance();
                        } catch (Exception e) {
                            throw new RuntimeException(StringTemplate.STR."Failed to instantiate \{nodeType}", e);
                        }
                    });
                    nodeTypesRegistered++;
                }

                if (nodeTypesRegistered == 0) {
                    log.warn("No node implementations found via ServiceLoader");
                }

                // Register shutdown hook for graceful termination
                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    log.info("Shutdown hook triggered");
                    api.stop();
                    controller.close();
                    if (natsConnection != null) {
                        try {
                            natsConnection.close();
                        } catch (Exception e) {
                            log.error("Error closing NATS connection", e);
                        }
                    }
                }));

                // Start controller
                log.info("Starting workflow controller");
                controller.start();

                log.info("Orchestrator is running. Press Ctrl+C to stop.");

                // Keep main thread alive
                Thread.currentThread().join();
            }

        } catch (Exception e) {
            log.error("Fatal error", e);
            System.exit(1);
        }
    }

    private static OrchestratorConfig createDefaultConfig() {
        // Create default node config for build nodes
        NodeConfig.RetryPolicy retryPolicy = new NodeConfig.RetryPolicy(
                3,
                NodeConfig.RetryPolicy.BackoffType.EXPONENTIAL,
                Duration.ofSeconds(1),
                Duration.ofSeconds(60),
                2.0,
                true);

        NodeConfig buildNodeConfig = new NodeConfig(
                "build",
                1, // min instances
                5, // max instances
                Duration.ofSeconds(300), // idle timeout
                retryPolicy,
                Map.of() // no additional config
        );

        return new OrchestratorConfig(
                "nats://localhost:4222",
                Duration.ofSeconds(5),
                Duration.ofSeconds(30),
                Map.of("build", buildNodeConfig));
    }

    private static NodeRegistry getNodeRegistry(WorkflowController controller) {
        // Use reflection to access nodeRegistry field
        // In a production implementation, we'd expose this via a getter
        try {
            var field = WorkflowController.class.getDeclaredField("nodeRegistry");
            field.setAccessible(true);
            return (NodeRegistry) field.get(controller);
        } catch (Exception e) {
            log.warn("Could not access node registry, API will have limited functionality", e);
            return new NodeRegistry();
        }
    }

    private static int getApiPort() {
        String portStr = System.getProperty("orchestrator.api.port",
                           System.getenv().getOrDefault("ORCHESTRATOR_API_PORT", "8080"));
        try {
            return Integer.parseInt(portStr);
        } catch (NumberFormatException e) {
            log.warn("Invalid API port: {}, defaulting to 8080", portStr);
            return 8080;
        }
    }
}

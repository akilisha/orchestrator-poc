package io.orchestrator.api;

import io.javalin.Javalin;
import io.javalin.http.Context;
import io.javalin.plugin.bundled.CorsPluginConfig;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.orchestrator.controller.WorkflowController;
import io.orchestrator.node.NodeRegistry;
import io.orchestrator.node.Task;
import io.orchestrator.storage.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * REST API for orchestrator observability and control.
 */
public class OrchestratorApi {

    private static final Logger log = LoggerFactory.getLogger(OrchestratorApi.class);

    private final Javalin app;
    private final WorkflowController controller;
    private final NodeRegistry nodeRegistry;
    private final KeyValueStore keyValueStore;
    private final MeterRegistry meterRegistry;

    public OrchestratorApi(int port, WorkflowController controller,
                          NodeRegistry nodeRegistry, KeyValueStore keyValueStore,
                          MeterRegistry meterRegistry) {
        this.controller = controller;
        this.nodeRegistry = nodeRegistry;
        this.keyValueStore = keyValueStore;
        this.meterRegistry = meterRegistry;

        this.app = Javalin.create(config -> {
            config.plugins.enableCors(cors -> {
                cors.add(CorsPluginConfig::anyHost);
            });
        });

        setupRoutes();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down REST API");
            app.stop();
        }));

        app.start(port);
        log.info("REST API started on port {}", port);
    }

    private void setupRoutes() {
        // Health check
        app.get("/health", this::health);

        // Metrics endpoint (Prometheus format)
        app.get("/metrics", this::metrics);

        // Node endpoints
        app.get("/api/nodes", this::getNodes);
        app.get("/api/nodes/{nodeId}", this::getNode);

        // Task endpoints
        app.get("/api/tasks/{taskId}", this::getTask);

        // Controller endpoints
        app.get("/api/controller/status", this::getControllerStatus);
        app.post("/api/controller/shutdown", this::shutdownController);
    }

    private void health(Context ctx) {
        Map<String, Object> health = new HashMap<>();
        health.put("status", "UP");
        health.put("timestamp", System.currentTimeMillis());
        ctx.json(health);
    }

    private void metrics(Context ctx) {
        if (meterRegistry instanceof PrometheusMeterRegistry prometheusRegistry) {
            ctx.result(prometheusRegistry.scrape());
            ctx.contentType("text/plain; version=0.0.4");
        } else {
            // Fallback for non-Prometheus registries
            ctx.result("# Metrics endpoint requires PrometheusMeterRegistry");
            ctx.contentType("text/plain");
        }
    }

    private void getNodes(Context ctx) {
        List<Map<String, Object>> nodes = nodeRegistry.getAllNodes().stream()
            .map(nodeInfo -> {
                Map<String, Object> node = new HashMap<>();
                node.put("id", nodeInfo.getNodeId());
                node.put("type", nodeInfo.getNodeType());
                node.put("registeredAt", nodeInfo.getRegisteredAt().toString());
                node.put("lastHeartbeat", nodeInfo.getLastHeartbeat().toString());
                return node;
            })
            .collect(Collectors.toList());

        ctx.json(nodes);
    }

    private void getNode(Context ctx) {
        String nodeId = ctx.pathParam("nodeId");

        NodeRegistry.NodeInfo nodeInfo = nodeRegistry.getAllNodes().stream()
            .filter(n -> n.getNodeId().equals(nodeId))
            .findFirst()
            .orElse(null);

        if (nodeInfo == null) {
            ctx.status(404).json(Map.of("error", "Node not found"));
            return;
        }

        Map<String, Object> node = new HashMap<>();
        node.put("id", nodeInfo.getNodeId());
        node.put("type", nodeInfo.getNodeType());
        node.put("registeredAt", nodeInfo.getRegisteredAt().toString());
        node.put("lastHeartbeat", nodeInfo.getLastHeartbeat().toString());

        ctx.json(node);
    }

    private void getTask(Context ctx) {
        String taskId = ctx.pathParam("taskId");

        var taskOpt = keyValueStore.get(String.format("tasks/%s", taskId),
            Task.class);

        if (taskOpt.isEmpty()) {
            ctx.status(404).json(Map.of("error", "Task not found"));
            return;
        }

        Task task = taskOpt.get();
        Map<String, Object> taskMap = new HashMap<>();
        taskMap.put("id", task.getId());
        taskMap.put("workflowId", task.getWorkflowId());
        taskMap.put("type", task.getType());
        taskMap.put("status", task.getStatus().name());
        taskMap.put("assignedTo", task.getAssignedTo());
        taskMap.put("createdAt", task.getCreatedAt().toString());
        if (task.getStartedAt() != null) {
            taskMap.put("startedAt", task.getStartedAt().toString());
        }
        if (task.getCompletedAt() != null) {
            taskMap.put("completedAt", task.getCompletedAt().toString());
        }

        ctx.json(taskMap);
    }

    private void getControllerStatus(Context ctx) {
        Map<String, Object> status = new HashMap<>();
        status.put("nodeCount", nodeRegistry.getAllNodes().size());
        status.put("timestamp", System.currentTimeMillis());
        ctx.json(status);
    }

    private void shutdownController(Context ctx) {
        log.info("Shutdown requested via API");
        new Thread(() -> {
            try {
                Thread.sleep(1000); // Give time for response
                controller.close();
            } catch (Exception e) {
                log.error("Error during API-triggered shutdown", e);
            }
        }).start();

        ctx.json(Map.of("message", "Shutdown initiated"));
    }

    public void stop() {
        app.stop();
    }
}


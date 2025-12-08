package io.orchestrator.config;

import java.time.Duration;
import java.util.Map;

/**
 * Main configuration for the orchestrator.
 */
public record OrchestratorConfig(String natsUrl, Duration reconciliationInterval, Duration heartbeatTimeout,
                                 Map<String, NodeConfig> nodeConfigs) {

    public OrchestratorConfig(String natsUrl, Duration reconciliationInterval,
                              Duration heartbeatTimeout, Map<String, NodeConfig> nodeConfigs) {
        this.natsUrl = natsUrl;
        this.reconciliationInterval = reconciliationInterval;
        this.heartbeatTimeout = heartbeatTimeout;
        this.nodeConfigs = Map.copyOf(nodeConfigs);
    }

    public static OrchestratorConfig defaultConfig() {
        return new OrchestratorConfig(
                "nats://localhost:4222",
                Duration.ofSeconds(5),
                Duration.ofSeconds(30),
                Map.of()
        );
    }

    public NodeConfig getNodeConfig(String nodeType) {
        return nodeConfigs.get(nodeType);
    }
}


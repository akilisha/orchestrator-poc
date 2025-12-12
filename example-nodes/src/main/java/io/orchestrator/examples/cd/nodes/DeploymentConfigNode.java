package io.orchestrator.examples.cd.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * DeploymentConfigNode retrieves deployment configuration for target environment from git repo.
 * Triggered by: image.built
 * Publishes: config.retrieved
 */
public class DeploymentConfigNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(DeploymentConfigNode.class);

    @Override
    public String getType() {
        return "deployment-config";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("image.built");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "config.retrieved";
    }

    @Override
    protected String getFailureEventSubject() {
        return "config.retrieval.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            // Read image URI from KV
            String imageUriKey = "workflows/" + task.getWorkflowId() + "/image-uri";
            String imageUri = context.getKeyValueStore().get(imageUriKey, String.class)
                .orElseThrow(() -> new RuntimeException("Image URI not found in KV"));
            log.info("Read image URI from KV: {}", imageUri);

            log.info("Retrieving deployment config for task {} (image={})",
                task.getId(), imageUri);
            Thread.sleep(600); // Simulate git config fetch

            // In real implementation:
            // 1. Fetch deployment config from git (e.g., k8s manifests, docker-compose.yml)
            // 2. Substitute image URI in config
            // 3. Apply environment-specific overrides
            // 4. Validate configuration

            // Clean up consumed metadata
            context.getKeyValueStore().delete(imageUriKey);
            log.info("Cleaned up KV metadata: {}", imageUriKey);

            // Store deployment config path for downstream nodes
            String configPath = "/tmp/deploy-" + task.getWorkflowId() + "/k8s-manifest.yaml";
            String configPathKey = "workflows/" + task.getWorkflowId() + "/deploy-config";
            context.getKeyValueStore().put(configPathKey, configPath);
            log.info("Stored deployment config path in KV: {} -> {}", configPathKey, configPath);

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("config_path", configPath)
                .putMetadata("replicas", 3)
                .putMetadata("cpu_limit", "2000m")
                .putMetadata("memory_limit", "4Gi")
                .build();

        } catch (Exception e) {
            long durationMs = Duration.between(start, Instant.now()).toMillis();
            return TaskResult.builder()
                .success(false)
                .errorMessage(e.getMessage())
                .durationMs(durationMs)
                .build();
        }
    }
}

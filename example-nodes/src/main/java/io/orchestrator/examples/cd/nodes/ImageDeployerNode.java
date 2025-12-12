package io.orchestrator.examples.cd.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * ImageDeployerNode provisions and starts container in target environment.
 * Triggered by: config.retrieved
 * Publishes: image.deployed
 */
public class ImageDeployerNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(ImageDeployerNode.class);

    @Override
    public String getType() {
        return "image-deployer";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("config.retrieved");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "image.deployed";
    }

    @Override
    protected String getFailureEventSubject() {
        return "deployment.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            // Read deployment config path from KV
            String configPathKey = "workflows/" + task.getWorkflowId() + "/deploy-config";
            String configPath = context.getKeyValueStore().get(configPathKey, String.class)
                .orElseThrow(() -> new RuntimeException("Deployment config path not found in KV"));
            log.info("Read deployment config path from KV: {}", configPath);

            log.info("Deploying image for task {} using config at {}",
                task.getId(), configPath);
            Thread.sleep(1800); // Simulate deployment (kubectl apply, wait for rollout)

            // In real implementation:
            // 1. kubectl apply -f configPath
            // 2. kubectl rollout status deployment/myapp
            // 3. Wait for all pods to be ready
            // 4. Verify health checks pass
            // 5. Store deployment metadata

            // Clean up consumed metadata
            context.getKeyValueStore().delete(configPathKey);
            log.info("Cleaned up KV metadata: {}", configPathKey);

            // Store deployment endpoint for smoke tests
            String deploymentEndpoint = "https://myapp-staging.example.com";
            String endpointKey = "workflows/" + task.getWorkflowId() + "/deployment-endpoint";
            context.getKeyValueStore().put(endpointKey, deploymentEndpoint);
            log.info("Stored deployment endpoint in KV: {} -> {}", endpointKey, deploymentEndpoint);

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("deployment_endpoint", deploymentEndpoint)
                .putMetadata("pods_running", 3)
                .putMetadata("namespace", "production")
                .putMetadata("cluster", "us-east-1")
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

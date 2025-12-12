package io.orchestrator.examples.cd.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * ImageBuilderNode builds Docker image and publishes to registry.
 * Triggered by: release.info.read
 * Publishes: image.built
 */
public class ImageBuilderNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(ImageBuilderNode.class);

    @Override
    public String getType() {
        return "image-builder";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("release.info.read");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "image.built";
    }

    @Override
    protected String getFailureEventSubject() {
        return "image.build.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            // Read release info from KV
            String releaseInfoKey = "workflows/" + task.getWorkflowId() + "/release-info";
            String releaseInfo = context.getKeyValueStore().get(releaseInfoKey, String.class)
                .orElseThrow(() -> new RuntimeException("Release info not found in KV"));
            log.info("Read release info from KV: {}", releaseInfo);

            String[] parts = releaseInfo.split(":");
            String environment = parts[0];
            String version = parts[1];
            String commitSha = parts[2];

            log.info("Building Docker image for task {} (version={}, env={})",
                task.getId(), version, environment);
            Thread.sleep(2000); // Simulate Docker build + push

            // In real implementation:
            // 1. docker build -t myapp:version .
            // 2. docker tag myapp:version registry.io/myapp:version
            // 3. docker push registry.io/myapp:version
            // 4. Sign image with cosign
            // 5. Generate SBOM

            // Clean up consumed metadata
            context.getKeyValueStore().delete(releaseInfoKey);
            log.info("Cleaned up KV metadata: {}", releaseInfoKey);

            // Store image URI for downstream nodes
            String imageUri = "registry.io/myapp:" + version;
            String imageUriKey = "workflows/" + task.getWorkflowId() + "/image-uri";
            context.getKeyValueStore().put(imageUriKey, imageUri);
            log.info("Stored image URI in KV: {} -> {}", imageUriKey, imageUri);

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("image_uri", imageUri)
                .putMetadata("version", version)
                .putMetadata("environment", environment)
                .putMetadata("image_size_mb", 245)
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

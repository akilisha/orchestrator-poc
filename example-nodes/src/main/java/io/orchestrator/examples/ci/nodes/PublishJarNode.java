package io.orchestrator.examples.ci.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * PublishJarNode that publishes JAR to artifact repository in response to approval.granted events.
 */
public class PublishJarNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(PublishJarNode.class);

    @Override
    public String getType() {
        return "publish-jar";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("approval.granted");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "jar.published";
    }

    @Override
    protected String getFailureEventSubject() {
        return "publish.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            // Read JAR path from KV (final consumer - will clean up after use)
            String jarPathKey = "workflows/" + task.getWorkflowId() + "/artifacts/jar-path";
            String jarPath = context.getKeyValueStore().get(jarPathKey, String.class)
                .orElseThrow(() -> new RuntimeException("JAR path not found in KV"));
            log.info("Read JAR path from KV: {}", jarPath);

            log.info("Publishing JAR to artifact repository for task {} (JAR at {})", task.getId(), jarPath);
            Thread.sleep(900); // Simulate upload time

            // In a real implementation, this would:
            // 1. Retrieve JAR artifact from jarPath
            // 2. Generate POM file with metadata
            // 3. Sign artifact (GPG signing)
            // 4. Upload to Maven Central, Nexus, or Artifactory
            // 5. Update artifact index
            // 6. Send notification of successful release

            // Clean up consumed metadata (KV cleanup pattern - we're the final consumer)
            context.getKeyValueStore().delete(jarPathKey);
            log.info("Cleaned up KV metadata: {} (final consumer)", jarPathKey);

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            String publishedUrl = "https://repo.maven.apache.org/maven2/com/example/myapp/1.0.0/myapp-1.0.0.jar";

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("repository", "maven-central")
                .putMetadata("group_id", "com.example")
                .putMetadata("artifact_id", "myapp")
                .putMetadata("version", "1.0.0")
                .putMetadata("published_url", publishedUrl)
                .putMetadata("jar_path", jarPath)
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

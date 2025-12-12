package io.orchestrator.examples.cd.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * ReleaseReaderNode reads git release information including deployment environment tags.
 * Triggered by: git.release
 * Publishes: release.info.read
 */
public class ReleaseReaderNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(ReleaseReaderNode.class);

    @Override
    public String getType() {
        return "release-reader";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("git.release");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "release.info.read";
    }

    @Override
    protected String getFailureEventSubject() {
        return "release.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            log.info("Reading git release information for task {}", task.getId());
            Thread.sleep(500); // Simulate git API call

            // In real implementation:
            // 1. Call git API to fetch release details
            // 2. Parse release tags (e.g., "env:production", "version:1.2.3")
            // 3. Extract target environment from tags
            // 4. Retrieve commit SHA and release notes

            String environment = "production";
            String version = "v1.2.3";
            String commitSha = "abc123def456";

            // Store release info path in KV for downstream nodes
            String releaseInfoKey = "workflows/" + task.getWorkflowId() + "/release-info";
            String releaseInfo = environment + ":" + version + ":" + commitSha;
            context.getKeyValueStore().put(releaseInfoKey, releaseInfo);
            log.info("Stored release info in KV: {} -> {}", releaseInfoKey, releaseInfo);

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("environment", environment)
                .putMetadata("version", version)
                .putMetadata("commit_sha", commitSha)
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

package io.orchestrator.examples.ci.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Example BuildNode that executes builds in response to git.pushed events.
 * This is a simplified implementation for demonstration purposes.
 */
public class BuildNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(BuildNode.class);

    @Override
    public String getType() {
        return "build";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("git.pushed");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "build.completed";
    }

    @Override
    protected String getFailureEventSubject() {
        return "build.failed";
    }

    /**
     * Execute the actual build process.
     * This is a simplified implementation - in production, this would
     * clone repositories, run Maven/Gradle builds, etc.
     */
    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            // Simulate build work
            log.info("Building task {}", task.getId());
            Thread.sleep(1000); // Simulate build time

            // In a real implementation, this would:
            // 1. Get source artifact (git repository URL)
            // 2. Clone repository
            // 3. Run build command (Maven, Gradle, etc.)
            // 4. Upload build artifacts
            // 5. Store artifact metadata

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("build_output", "Build completed successfully")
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

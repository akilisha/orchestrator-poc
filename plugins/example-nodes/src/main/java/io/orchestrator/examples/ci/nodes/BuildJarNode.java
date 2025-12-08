package io.orchestrator.examples.ci.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * BuildJarNode that packages compiled code into JAR in response to unittest.completed events.
 */
public class BuildJarNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(BuildJarNode.class);

    @Override
    public String getType() {
        return "build-jar";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("unittest.completed");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "jar.built";
    }

    @Override
    protected String getFailureEventSubject() {
        return "jar.build.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            // Read test results path from KV (consuming metadata produced by UnitTestNode)
            String testResultsKey = "workflows/" + task.getWorkflowId() + "/artifacts/test-results";
            String testResultsPath = context.getKeyValueStore().get(testResultsKey, String.class)
                .orElseThrow(() -> new RuntimeException("Test results path not found in KV"));
            log.info("Read test results path from KV: {}", testResultsPath);

            log.info("Building JAR for task {} (tests passed at {})", task.getId(), testResultsPath);
            Thread.sleep(600); // Simulate JAR packaging time

            // In a real implementation, this would:
            // 1. Collect all .class files
            // 2. Include resources (properties, XML, etc.)
            // 3. Generate MANIFEST.MF
            // 4. Create JAR archive
            // 5. Optionally sign the JAR
            // 6. Upload to temporary storage

            // Clean up consumed metadata (KV cleanup pattern)
            context.getKeyValueStore().delete(testResultsKey);
            log.info("Cleaned up KV metadata: {}", testResultsKey);

            // Store JAR path for downstream nodes (scan, smoketest, publish)
            String jarPath = "/tmp/build-" + task.getWorkflowId() + "/myapp-1.0.0.jar";
            String jarPathKey = "workflows/" + task.getWorkflowId() + "/artifacts/jar-path";
            context.getKeyValueStore().put(jarPathKey, jarPath);
            log.info("Stored JAR path in KV: {} -> {}", jarPathKey, jarPath);

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("jar_path", jarPath)
                .putMetadata("jar_size_bytes", 2_457_600)
                .putMetadata("classes_included", 47)
                .putMetadata("jar_name", "myapp-1.0.0.jar")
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

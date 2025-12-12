package io.orchestrator.examples.ci.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * ScanJarNode that performs security scanning on JAR in response to jar.built events.
 */
public class ScanJarNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(ScanJarNode.class);

    @Override
    public String getType() {
        return "scan-jar";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("jar.built");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "scan.completed";
    }

    @Override
    protected String getFailureEventSubject() {
        return "scan.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            log.info("Scanning JAR for security vulnerabilities for task {}", task.getId());
            Thread.sleep(1200); // Simulate security scanning time

            // In a real implementation, this would:
            // 1. Download JAR artifact
            // 2. Run vulnerability scanners (OWASP Dependency Check, Snyk, etc.)
            // 3. Check for known CVEs
            // 4. Analyze dependencies
            // 5. Generate security report
            // 6. Fail if critical vulnerabilities found

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("vulnerabilities_critical", 0)
                .putMetadata("vulnerabilities_high", 0)
                .putMetadata("vulnerabilities_medium", 2)
                .putMetadata("vulnerabilities_low", 5)
                .putMetadata("dependencies_scanned", 23)
                .putMetadata("scan_result", "PASSED")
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

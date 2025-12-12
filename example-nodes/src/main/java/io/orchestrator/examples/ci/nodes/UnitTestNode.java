package io.orchestrator.examples.ci.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Example UnitTestNode that runs unit tests in response to build.completed events.
 * This is a simplified implementation for demonstration purposes.
 */
public class UnitTestNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(UnitTestNode.class);

    @Override
    public String getType() {
        return "test";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("compile.completed");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "unittest.completed";
    }

    @Override
    protected String getFailureEventSubject() {
        return "unittest.failed";
    }

    /**
     * Execute the actual unit tests.
     * This is a simplified implementation - in production, this would
     * run JUnit, TestNG, or similar test frameworks.
     */
    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            // Read compiled classes path from KV (consuming metadata produced by CompileNode)
            String compileOutputKey = "workflows/" + task.getWorkflowId() + "/artifacts/compile-output";
            String classesPath = context.getKeyValueStore().get(compileOutputKey, String.class)
                .orElseThrow(() -> new RuntimeException("Compiled classes path not found in KV"));
            log.info("Read compiled classes path from KV: {}", classesPath);

            // Simulate test execution using the compiled classes
            log.info("Running tests for task {} using classes from {}", task.getId(), classesPath);
            Thread.sleep(1500); // Simulate test time

            // In a real implementation, this would:
            // 1. Get build artifact (JAR, Docker image, etc.)
            // 2. Set up test environment
            // 3. Run test suite (JUnit, TestNG, etc.)
            // 4. Collect test results and coverage
            // 5. Upload test reports

            // Clean up consumed metadata (KV cleanup pattern)
            context.getKeyValueStore().delete(compileOutputKey);
            log.info("Cleaned up KV metadata: {}", compileOutputKey);

            // Store test results path for downstream nodes
            String testResultsPath = "/tmp/test-" + task.getWorkflowId() + "/results.xml";
            String testResultsKey = "workflows/" + task.getWorkflowId() + "/artifacts/test-results";
            context.getKeyValueStore().put(testResultsKey, testResultsPath);
            log.info("Stored test results path in KV: {} -> {}", testResultsKey, testResultsPath);

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("test_output", "All tests passed")
                .putMetadata("tests_run", 150)
                .putMetadata("tests_passed", 150)
                .putMetadata("coverage_percent", 85)
                .putMetadata("test_results_path", testResultsPath)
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

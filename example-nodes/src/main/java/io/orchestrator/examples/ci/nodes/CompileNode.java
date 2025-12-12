package io.orchestrator.examples.ci.nodes;

import io.orchestrator.node.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * CompileNode that compiles source code in response to git.pushed events.
 */
public class CompileNode extends AbstractNode {

    private static final Logger log = LoggerFactory.getLogger(CompileNode.class);

    @Override
    public String getType() {
        return "compile";
    }

    @Override
    public List<String> getSubscriptions() {
        return List.of("git.pushed");
    }

    @Override
    protected String getSuccessEventSubject() {
        return "compile.completed";
    }

    @Override
    protected String getFailureEventSubject() {
        return "compile.failed";
    }

    @Override
    protected TaskResult doExecute(Task task) throws Exception {
        Instant start = Instant.now();

        try {
            log.info("Compiling source code for task {}", task.getId());
            Thread.sleep(800); // Simulate compilation time

            // In a real implementation, this would:
            // 1. Fetch source code from git repository
            // 2. Resolve dependencies
            // 3. Run javac or other compiler
            // 4. Generate .class files
            // 5. Report compilation errors/warnings

            // Store artifact path in KV for downstream nodes (not the artifact itself!)
            String classesPath = "/tmp/compile-" + task.getWorkflowId() + "/classes/";
            String kvKey = "workflows/" + task.getWorkflowId() + "/artifacts/compile-output";
            context.getKeyValueStore().put(kvKey, classesPath);
            log.info("Stored compiled classes path in KV: {} -> {}", kvKey, classesPath);

            long durationMs = Duration.between(start, Instant.now()).toMillis();

            return TaskResult.builder()
                .success(true)
                .durationMs(durationMs)
                .putMetadata("compiled_files", 47)
                .putMetadata("warnings", 2)
                .putMetadata("source_files", 52)
                .putMetadata("artifact_path", classesPath)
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

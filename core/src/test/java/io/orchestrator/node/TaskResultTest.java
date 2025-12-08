package io.orchestrator.node;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TaskResultTest {

    @Test
    void testTaskResultSuccess() {
        TaskResult result = TaskResult.ofSuccess();

        assertThat(result.success()).isTrue();
        assertThat(result.errorMessage()).isNull();
    }

    @Test
    void testTaskResultFailure() {
        TaskResult result = TaskResult.ofFailure("Build failed");

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage()).isEqualTo("Build failed");
    }

    @Test
    void testTaskResultBuilder() {
        TaskResult result = TaskResult.builder()
                .success(true)
                .durationMs(5000)
                .addArtifact("artifact-1")
                .addArtifact("artifact-2")
                .putMetadata("key", "value")
                .build();

        assertThat(result.success()).isTrue();
        assertThat(result.durationMs()).isEqualTo(5000);
        assertThat(result.artifacts()).containsExactly("artifact-1", "artifact-2");
        assertThat(result.metadata()).containsEntry("key", "value");
    }
}



